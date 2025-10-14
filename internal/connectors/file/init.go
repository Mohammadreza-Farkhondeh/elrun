package file

import "github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"

func init() {
	connectors.MustRegister(&Factory{})
}
