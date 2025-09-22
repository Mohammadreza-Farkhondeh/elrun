package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/resume"
)

type Pipeline struct {
	source   connectors.Source
	sink     connectors.Sink
	config   config.PipelineConfig
	resume   *resume.Manager
	log      *zap.Logger
	stats    *Stats
	statsMux sync.RWMutex
}

type Stats struct {
	TotalBytes        int64
	TransferredBytes  int64
	ElapsedTime       time.Duration
	ThroughputMBps    float64
	ChunksTransferred int64
	ChunksSkipped     int64
	StartTime         time.Time
}

func New(source connectors.Source, sink connectors.Sink, pipelineConfig config.PipelineConfig, resumeConfig config.ResumeConfig, log *zap.Logger) *Pipeline {
	var resumeManager *resume.Manager

	if resumeConfig.Enabled {
		resumeManager, _ = resume.NewManager(resumeConfig.File, "source-uri", "sink-uri")
	}

	return &Pipeline{
		source: source,
		sink:   sink,
		config: pipelineConfig,
		resume: resumeManager,
		log:    log,
		stats: &Stats{
			StartTime: time.Now(),
		},
	}
}

func (p *Pipeline) Run(ctx context.Context) error {
	p.log.Info("Starting pipeline execution")
	p.updateStartTime()

	if size := p.source.Size(); size > 0 {
		p.updateTotalBytes(size)
		if p.resume != nil {
			p.resume.SetTotalSize(size)
		}
		p.log.Info("Source size detected", zap.Int64("bytes", size))
	}

	chunkCh, errCh := p.source.Read(ctx, p.config.ChunkSize)

	var wg sync.WaitGroup
	workerErrCh := make(chan error, p.config.Workers)

	for i := 0; i < p.config.Workers; i++ {
		wg.Add(1)
		go p.worker(ctx, chunkCh, workerErrCh, &wg, i)
	}

	go func() {
		wg.Wait()
		close(workerErrCh)
	}()

	var sourceErr, workerErr error
	sourceErrReceived := false
	workersCompleted := false

	for !sourceErrReceived || !workersCompleted {
		select {
		case err := <-errCh:
			sourceErrReceived = true
			if err != nil {
				p.log.Error("Source error", zap.Error(err))
				sourceErr = err
			}
		case err := <-workerErrCh:
			workersCompleted = true
			if err != nil {
				p.log.Error("Worker error", zap.Error(err))
				workerErr = err
			}
		case <-ctx.Done():
			p.log.Info("Pipeline cancelled")
			if p.resume != nil {
				if err := p.resume.SetStatus("paused"); err != nil {
					p.log.Warn("Failed to update resume status", zap.Error(err))
				}
			}
			return ctx.Err()
		}
	}

	if sourceErr != nil || workerErr != nil {
		if p.resume != nil {
			if err := p.resume.SetStatus("failed"); err != nil {
				p.log.Warn("Failed to update resume status", zap.Error(err))
			}
		}
		if sourceErr != nil {
			return fmt.Errorf("source error: %w", sourceErr)
		}
		return fmt.Errorf("worker error: %w", workerErr)
	}

	p.log.Info("Pipeline completed successfully")
	if p.resume != nil {
		if err := p.resume.SetStatus("completed"); err != nil {
			p.log.Warn("Failed to update resume status", zap.Error(err))
		}
	}

	p.logFinalStats()
	return nil
}

func (p *Pipeline) worker(ctx context.Context, chunkCh <-chan connectors.Chunk, errCh chan<- error, wg *sync.WaitGroup, workerID int) {
	defer wg.Done()

	var chunksTransferred, chunksSkipped int64

	for {
		select {
		case chunk, ok := <-chunkCh:
			if !ok {
				p.log.Debug("Worker completed",
					zap.Int("worker_id", workerID),
					zap.Int64("chunks_transferred", chunksTransferred),
					zap.Int64("chunks_skipped", chunksSkipped))
				return
			}

			if p.resume != nil && p.resume.IsChunkComplete(chunk.Offset) {
				chunksSkipped++
				p.updateTransferredBytes(chunk.Size)
				p.updateChunksSkipped(1)
				p.log.Debug("Skipping completed chunk",
					zap.String("chunk_id", chunk.ID),
					zap.Int64("offset", chunk.Offset))
				continue
			}

			if err := p.sink.Write(ctx, chunk); err != nil {
				errCh <- fmt.Errorf("failed to write chunk %s: %w", chunk.ID, err)
				return
			}

			if p.resume != nil {
				if err := p.resume.MarkChunkComplete(chunk.Offset, chunk.Size, chunk.Checksum); err != nil {
					p.log.Warn("Failed to update resume state", zap.Error(err))
				}
			}

			chunksTransferred++
			p.updateTransferredBytes(chunk.Size)
			p.updateChunksTransferred(1)

			if chunksTransferred%50 == 0 {
				stats := p.GetStats()
				progress := float64(0)
				if stats.TotalBytes > 0 {
					progress = float64(stats.TransferredBytes) / float64(stats.TotalBytes) * 100
				}

				p.log.Info("Transfer progress",
					zap.Int("worker_id", workerID),
					zap.Float64("progress_percent", progress),
					zap.Int64("transferred_bytes", stats.TransferredBytes),
					zap.Int64("total_bytes", stats.TotalBytes),
					zap.Float64("throughput_mbps", stats.ThroughputMBps),
					zap.Int64("chunks_transferred", chunksTransferred))
			}

		case <-ctx.Done():
			errCh <- ctx.Err()
			return
		}
	}
}

func (p *Pipeline) updateStartTime() {
	p.statsMux.Lock()
	p.stats.StartTime = time.Now()
	p.statsMux.Unlock()
}

func (p *Pipeline) updateTotalBytes(bytes int64) {
	p.statsMux.Lock()
	p.stats.TotalBytes = bytes
	p.statsMux.Unlock()
}

func (p *Pipeline) updateTransferredBytes(bytes int64) {
	p.statsMux.Lock()
	p.stats.TransferredBytes += bytes
	p.statsMux.Unlock()
}

func (p *Pipeline) updateChunksTransferred(count int64) {
	p.statsMux.Lock()
	p.stats.ChunksTransferred += count
	p.statsMux.Unlock()
}

func (p *Pipeline) updateChunksSkipped(count int64) {
	p.statsMux.Lock()
	p.stats.ChunksSkipped += count
	p.statsMux.Unlock()
}

func (p *Pipeline) GetStats() Stats {
	p.statsMux.RLock()
	defer p.statsMux.RUnlock()

	elapsed := time.Since(p.stats.StartTime)
	var throughput float64
	if elapsed.Seconds() > 0 {
		throughput = float64(p.stats.TransferredBytes) / 1024 / 1024 / elapsed.Seconds()
	}

	return Stats{
		TotalBytes:        p.stats.TotalBytes,
		TransferredBytes:  p.stats.TransferredBytes,
		ElapsedTime:       elapsed,
		ThroughputMBps:    throughput,
		ChunksTransferred: p.stats.ChunksTransferred,
		ChunksSkipped:     p.stats.ChunksSkipped,
		StartTime:         p.stats.StartTime,
	}
}

func (p *Pipeline) logFinalStats() {
	stats := p.GetStats()
	p.log.Info("Transfer completed",
		zap.Int64("total_bytes", stats.TotalBytes),
		zap.Int64("transferred_bytes", stats.TransferredBytes),
		zap.Duration("elapsed", stats.ElapsedTime),
		zap.Float64("average_throughput_mbps", stats.ThroughputMBps),
		zap.Int64("chunks_transferred", stats.ChunksTransferred),
		zap.Int64("chunks_skipped", stats.ChunksSkipped))
}
