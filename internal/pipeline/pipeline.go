package pipeline

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/resume"
	"github.com/prometheus/client_go/prometheus"
	"github.com/prometheus/client_go/prometheus/promauto"
	"github.comcom/schollz/progressbar/v3"
	"go.uber.org/zap"
)

var (
	transferredBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "elrun_transferred_bytes_total",
		Help: "The total number of bytes transferred.",
	})
	chunksTransferred = promauto.NewCounter(prometheus.CounterOpts{
		Name: "elrun_chunks_transferred_total",
		Help: "The total number of chunks transferred.",
	})
	chunksSkipped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "elrun_chunks_skipped_total",
		Help: "The total number of chunks skipped due to resume.",
	})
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

	totalBytes := p.source.Size()
	if totalBytes > 0 {
		p.updateTotalBytes(totalBytes)
		if p.resume != nil {
			p.resume.SetTotalSize(totalBytes)
		}
		p.log.Info("Source size detected", zap.Int64("bytes", totalBytes))
	}

	bar := progressbar.NewOptions64(
		totalBytes,
		progressbar.OptionSetDescription("Transferring"),
		progressbar.OptionSetWriter(os.Stderr),
		progressbar.OptionShowBytes(true),
		progressbar.OptionSetWidth(15),
		progressbar.OptionThrottle(65*time.Millisecond),
		progressbar.OptionShowCount(),
		progressbar.OptionOnCompletion(func() {
			fmt.Fprint(os.Stderr, "\n")
		}),
		progressbar.OptionSpinnerType(14),
		progressbar.OptionFullWidth(),
	)

	barCtx, cancelBar := context.WithCancel(ctx)
	defer cancelBar()
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				stats := p.GetStats()
				bar.Set64(stats.TransferredBytes)
			case <-barCtx.Done():
				bar.Finish()
				return
			}
		}
	}()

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
		case err, ok := <-errCh:
			if !ok {
				sourceErrReceived = true
				continue
			}
			sourceErrReceived = true
			if err != nil {
				p.log.Error("Source error", zap.Error(err))
				sourceErr = err
			}
		case err, ok := <-workerErrCh:
			if !ok {
				workersCompleted = true
				continue
			}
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

	initialDelay, err := time.ParseDuration(p.config.RetryDelay)
	if err != nil {
		initialDelay = 1 * time.Second
	}

	for chunk := range chunkCh {
		if p.resume != nil && p.resume.IsChunkComplete(chunk.Offset) {
			p.updateTransferredBytes(chunk.Size)
			p.updateChunksSkipped(1)
			p.log.Debug("Skipping completed chunk",
				zap.String("chunk_id", chunk.ID),
				zap.Int64("offset", chunk.Offset))
			continue
		}

		var writeErr error
		for attempt := 0; attempt <= p.config.MaxRetries; attempt++ {
			if err := p.sink.Write(ctx, chunk); err == nil {
				writeErr = nil
				break
			} else {
				writeErr = err
			}

			if attempt == p.config.MaxRetries {
				break
			}

			delay := initialDelay * time.Duration(1<<attempt)
			p.log.Warn("Failed to write chunk, retrying...",
				zap.Int("worker_id", workerID),
				zap.String("chunk_id", chunk.ID),
				zap.Error(writeErr),
				zap.Int("attempt", attempt+1),
				zap.Duration("delay", delay),
			)

			select {
			case <-time.After(delay):
				continue
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}

		if writeErr != nil {
			errCh <- fmt.Errorf("failed to write chunk %s after %d retries: %w", chunk.ID, p.config.MaxRetries, writeErr)
			return
		}

		if p.resume != nil {
			if err := p.resume.MarkChunkComplete(chunk.Offset, chunk.Size, chunk.Checksum); err != nil {
				p.log.Warn("Failed to update resume state", zap.Error(err))
			}
		}

		p.updateTransferredBytes(chunk.Size)
		p.updateChunksTransferred(1)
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
	transferredBytes.Add(float64(bytes))
}

func (p *Pipeline) updateChunksTransferred(count int64) {
	p.statsMux.Lock()
	p.stats.ChunksTransferred += count
	p.statsMux.Unlock()
	chunksTransferred.Add(float64(count))
}

func (p *Pipeline) updateChunksSkipped(count int64) {
	p.statsMux.Lock()
	p.stats.ChunksSkipped += count
	p.statsMux.Unlock()
	chunksSkipped.Add(float64(count))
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
