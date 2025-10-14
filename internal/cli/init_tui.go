package cli

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/charmbracelet/bubbles/list"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
)

type initStep int

const (
	stepChooseSourceType initStep = iota
	stepSourceURI
	stepSourceArgs
	stepChooseSinkType
	stepSinkURI
	stepSinkArgs
	stepPipeline
	stepResumeLogger
	stepConfirm
	stepDone
)

type item struct{ title, desc string }

func (i item) FilterValue() string { return i.title }
func (i item) Title() string       { return i.title }
func (i item) Description() string { return i.desc }

type InitModel struct {
	cfg *config.Config

	step initStep

	typeList      list.Model
	textInput     textinput.Model
	keyInput      textinput.Model
	valueInput    textinput.Model
	argsBuffer    map[string]interface{}
	errors        []string
	confirmMsg    string
	writePath     string
	quitting      bool
	width, height int
}

func NewInitModel() *InitModel {
	types := connectors.ListTypes()
	items := make([]list.Item, 0, len(types))
	for _, t := range types {
		items = append(items, item{title: t, desc: fmt.Sprintf("Connector: %s", t)})
	}

	l := list.New(items, list.NewDefaultDelegate(), 0, 7)
	l.Title = "Choose connector type (enter to select, arrows to move)"
	ti := textinput.New()
	ti.Placeholder = ""
	ti.CharLimit = 512
	ti.Width = 60

	keyI := textinput.New()
	keyI.Placeholder = "arg key (leave empty to finish)"
	keyI.CharLimit = 128
	keyI.Width = 40

	valI := textinput.New()
	valI.Placeholder = "arg value"
	valI.CharLimit = 512
	valI.Width = 60

	return &InitModel{
		cfg:        &config.Config{},
		step:       stepChooseSourceType,
		typeList:   l,
		textInput:  ti,
		keyInput:   keyI,
		valueInput: valI,
		argsBuffer: map[string]interface{}{},
		writePath:  "./elrun.yaml",
	}
}

func (m *InitModel) Init() tea.Cmd {
	return nil
}

func (m *InitModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch m.step {
		case stepChooseSourceType:
			if msg.String() == "enter" {
				if sel, ok := m.typeList.SelectedItem().(item); ok {
					m.cfg = config.Default()
					m.cfg.Source.Type = sel.title
					m.step = stepSourceURI
					m.textInput.SetValue("")
					m.textInput.Placeholder = "source URI (e.g. file:///path or postgres://...)"
				}
			} else if msg.String() == "ctrl+c" || msg.String() == "q" {
				m.quitting = true
				m.step = stepDone
			} else {
				var cmd tea.Cmd
				m.typeList, cmd = m.typeList.Update(msg)
				return m, cmd
			}
		case stepSourceURI:
			if msg.String() == "enter" {
				val := strings.TrimSpace(m.textInput.Value())
				if val == "" {
					m.errors = append(m.errors, "source URI required")
					return m, nil
				}
				m.cfg.Source = config.SourceConfig{Type: m.cfg.Source.Type, URI: val, Args: map[string]interface{}{}}
				m.step = stepSourceArgs
				m.keyInput.SetValue("")
				m.valueInput.SetValue("")
			} else if msg.String() == "esc" {
				m.step = stepChooseSourceType
			} else {
				var cmd tea.Cmd
				m.textInput, cmd = m.textInput.Update(msg)
				return m, cmd
			}
		case stepSourceArgs:
			// key/value loop; empty key means done
			if msg.String() == "enter" && m.keyInput.Value() == "" {
				// finished
				m.cfg.Source.Args = m.argsBuffer
				m.argsBuffer = map[string]interface{}{}
				// proceed to sink type
				// refresh list to choose sink
				types := connectors.ListTypes()
				items := make([]list.Item, 0, len(types))
				for _, t := range types {
					items = append(items, item{title: t, desc: fmt.Sprintf("Connector: %s", t)})
				}
				m.typeList.SetItems(items)
				m.typeList.Title = "Choose sink connector type"
				m.step = stepChooseSinkType
			} else if msg.String() == "enter" {
				// capture key/value
				k := strings.TrimSpace(m.keyInput.Value())
				v := strings.TrimSpace(m.valueInput.Value())
				if k != "" {
					// try parse as int/bool/float
					if i, err := strconv.Atoi(v); err == nil {
						m.argsBuffer[k] = i
					} else if b, err := strconv.ParseBool(v); err == nil {
						m.argsBuffer[k] = b
					} else if f, err := strconv.ParseFloat(v, 64); err == nil {
						m.argsBuffer[k] = f
					} else {
						m.argsBuffer[k] = v
					}
				}
				m.keyInput.SetValue("")
				m.valueInput.SetValue("")
			} else if msg.String() == "esc" {
				m.step = stepSourceURI
			} else {
				// forward to inputs: first key then value
				if m.keyInput.Focused() {
					var cmd tea.Cmd
					m.keyInput, cmd = m.keyInput.Update(msg)
					return m, cmd
				}
				var cmd tea.Cmd
				m.valueInput, cmd = m.valueInput.Update(msg)
				return m, cmd
			}

		case stepChooseSinkType:
			if msg.String() == "enter" {
				if sel, ok := m.typeList.SelectedItem().(item); ok {
					m.cfg.Sink = config.SinkConfig{Type: sel.title, Args: map[string]interface{}{}}
					m.step = stepSinkURI
					m.textInput.SetValue("")
					m.textInput.Placeholder = "sink URI (e.g. file:///path or s3://bucket/... )"
				}
			} else if msg.String() == "ctrl+c" || msg.String() == "q" {
				m.quitting = true
				m.step = stepDone
			} else {
				var cmd tea.Cmd
				m.typeList, cmd = m.typeList.Update(msg)
				return m, cmd
			}
		case stepSinkURI:
			if msg.String() == "enter" {
				val := strings.TrimSpace(m.textInput.Value())
				if val == "" {
					m.errors = append(m.errors, "sink URI required")
					return m, nil
				}
				m.cfg.Sink.URI = val
				m.step = stepSinkArgs
				m.keyInput.SetValue("")
				m.valueInput.SetValue("")
			} else if msg.String() == "esc" {
				m.step = stepChooseSinkType
			} else {
				var cmd tea.Cmd
				m.textInput, cmd = m.textInput.Update(msg)
				return m, cmd
			}
		case stepSinkArgs:
			if msg.String() == "enter" && m.keyInput.Value() == "" {
				m.cfg.Sink.Args = m.argsBuffer
				m.argsBuffer = map[string]interface{}{}
				m.step = stepPipeline
				m.textInput.SetValue(fmt.Sprintf("%d", m.cfg.Pipeline.ChunkSize))
				m.textInput.Placeholder = "chunk size in bytes (e.g. 16777216)"
			} else if msg.String() == "enter" {
				k := strings.TrimSpace(m.keyInput.Value())
				v := strings.TrimSpace(m.valueInput.Value())
				if k != "" {
					if i, err := strconv.Atoi(v); err == nil {
						m.argsBuffer[k] = i
					} else if b, err := strconv.ParseBool(v); err == nil {
						m.argsBuffer[k] = b
					} else if f, err := strconv.ParseFloat(v, 64); err == nil {
						m.argsBuffer[k] = f
					} else {
						m.argsBuffer[k] = v
					}
				}
				m.keyInput.SetValue("")
				m.valueInput.SetValue("")
			} else {
				if m.keyInput.Focused() {
					var cmd tea.Cmd
					m.keyInput, cmd = m.keyInput.Update(msg)
					return m, cmd
				}
				var cmd tea.Cmd
				m.valueInput, cmd = m.valueInput.Update(msg)
				return m, cmd
			}
		case stepPipeline:
			if msg.String() == "enter" {
				v := strings.TrimSpace(m.textInput.Value())
				if v == "" {
					v = fmt.Sprintf("%d", m.cfg.Pipeline.ChunkSize)
				}
				if i, err := strconv.ParseInt(v, 10, 64); err == nil && i > 0 {
					m.cfg.Pipeline.ChunkSize = i
					m.textInput.SetValue(fmt.Sprintf("%d", m.cfg.Pipeline.Workers))
					m.textInput.Placeholder = "workers (0 = auto)"
					m.step = stepResumeLogger
				} else {
					m.errors = append(m.errors, "invalid chunk size")
				}
			} else if msg.String() == "esc" {
				m.step = stepSinkArgs
			} else {
				var cmd tea.Cmd
				m.textInput, cmd = m.textInput.Update(msg)
				return m, cmd
			}
		case stepResumeLogger:
			if msg.String() == "enter" {
				v := strings.TrimSpace(m.textInput.Value())
				if v == "" {
					v = "0"
				}
				w, err := strconv.Atoi(v)
				if err != nil || w < 0 {
					m.errors = append(m.errors, "invalid workers value")
					return m, nil
				}
				m.cfg.Pipeline.Workers = w

				m.textInput.SetValue(m.writePath)
				m.textInput.Placeholder = "config write path (enter to confirm)"
				m.step = stepConfirm
			} else if msg.String() == "esc" {
				m.step = stepPipeline
			} else {
				var cmd tea.Cmd
				m.textInput, cmd = m.textInput.Update(msg)
				return m, cmd
			}
		case stepConfirm:
			if msg.String() == "enter" {
				m.writePath = strings.TrimSpace(m.textInput.Value())
				if m.writePath == "" {
					m.errors = append(m.errors, "path cannot be empty")
					return m, nil
				}

				if err := validateConnectors(m.cfg); err != nil {
					m.errors = append(m.errors, fmt.Sprintf("validation: %v", err))
					return m, nil
				}

				if yaml, err := m.cfg.ToYAML(); err != nil {
					m.errors = append(m.errors, fmt.Sprintf("failed to write file: %v", err))
					return m, nil
				} else {
					// TODO: write to yaml
					fmt.Println(yaml, m.writePath)
				}

				m.confirmMsg = fmt.Sprintf("Wrote config to %s", m.writePath)
				m.step = stepDone
			} else if msg.String() == "esc" {
				m.step = stepResumeLogger
			} else {
				var cmd tea.Cmd
				m.textInput, cmd = m.textInput.Update(msg)
				return m, cmd
			}
		default:
			panic("unhandled default case")
		}
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.typeList.SetSize(m.width-4, m.height-6)
	}

	return m, nil
}

func (m *InitModel) View() string {
	if m.quitting {
		return "Aborted.\n"
	}
	var b strings.Builder
	switch m.step {
	case stepChooseSourceType:
		b.WriteString(m.typeList.View())
		b.WriteString("\n\nPress Enter to select; q/ctrl+c to quit.")
	case stepSourceURI:
		b.WriteString("SOURCE URI\n\n")
		b.WriteString(m.textInput.View())
		b.WriteString("\n\nEnter to continue, Esc to go back.")
	case stepSourceArgs:
		b.WriteString("SOURCE ARGS (key/value)\n\n")
		b.WriteString("Current args:\n")
		for k, v := range m.argsBuffer {
			b.WriteString(fmt.Sprintf("  %s: %v\n", k, v))
		}
		b.WriteString("\nAdd key then value and press Enter. Leave key blank and press Enter when done.\n\n")
		b.WriteString("Key: " + m.keyInput.View() + "\n")
		b.WriteString("Value: " + m.valueInput.View() + "\n")
	case stepChooseSinkType:
		b.WriteString(m.typeList.View())
		b.WriteString("\n\nPress Enter to select; q/ctrl+c to quit.")
	case stepSinkURI:
		b.WriteString("SINK URI\n\n")
		b.WriteString(m.textInput.View())
		b.WriteString("\n\nEnter to continue, Esc to go back.")
	case stepSinkArgs:
		b.WriteString("SINK ARGS (key/value)\n\n")
		for k, v := range m.argsBuffer {
			b.WriteString(fmt.Sprintf("  %s: %v\n", k, v))
		}
		b.WriteString("\nKey: " + m.keyInput.View() + "\n")
		b.WriteString("Value: " + m.valueInput.View() + "\n")
	case stepPipeline:
		b.WriteString("PIPELINE\n\n")
		b.WriteString("Chunk size in bytes: " + m.textInput.View() + "\n")
		b.WriteString("\nEnter to confirm, Esc to go back.")
	case stepResumeLogger:
		b.WriteString("WORKERS\n\n")
		b.WriteString("Workers (0 = auto): " + m.textInput.View() + "\n")
		b.WriteString("\nEnter to continue, Esc to go back.")
	case stepConfirm:
		b.WriteString("CONFIRM & WRITE\n\n")
		b.WriteString("Write config to: " + m.textInput.View() + "\n")
		b.WriteString("\nEnter to write, Esc to go back.")
	case stepDone:
		b.WriteString("Done.\n")
		if m.confirmMsg != "" {
			b.WriteString(m.confirmMsg + "\n")
		}
		b.WriteString("\n")
	}
	if len(m.errors) > 0 {
		b.WriteString("\nErrors:\n")
		for _, e := range m.errors {
			b.WriteString(" - " + e + "\n")
		}
	}
	return b.String()
}

func validateConnectors(cfg *config.Config) error {
	reg := connectors.GetRegistry()
	if factory, err := reg.GetFactory(cfg.Source.Type); err == nil {
		if err := factory.ValidateSource(config.SourceConfig{
			Type: cfg.Source.Type,
			URI:  cfg.Source.URI,
			Args: cfg.Source.Args,
		}); err != nil {
			return fmt.Errorf("source validation failed: %w", err)
		}
	}
	if factory, err := reg.GetFactory(cfg.Sink.Type); err == nil {
		if err := factory.ValidateSink(config.SinkConfig{
			Type: cfg.Sink.Type,
			URI:  cfg.Sink.URI,
			Args: cfg.Sink.Args,
		}); err != nil {
			return fmt.Errorf("sink validation failed: %w", err)
		}
	}
	return nil
}

func RunInteractiveInit(ctx context.Context) error {
	p := tea.NewProgram(NewInitModel(), tea.WithAltScreen())
	if err := p.Start(); err != nil {
		return fmt.Errorf("init UI failed: %w", err)
	}
	return nil
}
