package motifs

import (
	"time"

	"github.com/antonybholmes/go-sys/db"

	sysdb "github.com/antonybholmes/go-sys/db"
)

type (
	Dataset struct {
		db.Entity
		MotifCount int `json:"motifCount"`
	}

	Motif struct {
		Dataset *db.Entity `json:"dataset"`
		db.Entity
		MotifId string      `json:"motifId"`
		Genes   []string    `json:"genes"`
		Weights [][]float64 `json:"weights"`
	}

	MotifToGeneMap map[string]Motif

	MotifSearchResult struct {
		Paging *sysdb.RecordStats `json:"paging"`
		Motifs []*Motif           `json:"motifs"`
		Total  int                `json:"total"`
	}
)

const (
	CacheSize   = 100
	CacheExpiry = time.Hour

	MinSearchLen = 3
	MinPageSize  = 10
	MaxRecords   = 100
)
