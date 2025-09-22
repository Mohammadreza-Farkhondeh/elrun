package elasticsearch

import "github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"

func init() {
	connectors.MustRegister(&Factory{})
}
