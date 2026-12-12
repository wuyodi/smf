package processor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	smf_context "github.com/free5gc/smf/internal/context"
)

// ReservePersistedPFCPSEIDs runs after election and before PFCP or SBI starts.
// reportFSEIDs also contains a takeover's new identity before it is sent to N4,
// so a crash between the N4 reply and the snapshot write cannot recycle it.
func (p *Processor) ReservePersistedPFCPSEIDs(ctx context.Context) error {
	store, ok := p.smContextStore.(*mongoSMContextStore)
	if !ok || p.takeoverSet == "" {
		return nil
	}
	cursor, err := store.collection.Find(ctx, bson.M{"takeoverSet": p.takeoverSet},
		options.Find().SetProjection(bson.M{"reportFSEIDs": 1}))
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	var highest uint64
	for cursor.Next(ctx) {
		var row struct {
			Keys []string `bson:"reportFSEIDs"`
		}
		if err := cursor.Decode(&row); err != nil {
			return err
		}
		for _, key := range row.Keys {
			seid, err := persistedPFCPSEID(key)
			if err != nil {
				return err
			}
			highest = max(highest, seid)
		}
	}
	if err := cursor.Err(); err != nil {
		return err
	}
	if highest == math.MaxUint64 {
		return errors.New("persisted PFCP SEID space is exhausted")
	}
	smf_context.ReserveLocalSEID(highest)
	return nil
}

func persistedPFCPSEID(key string) (uint64, error) {
	pos := strings.LastIndexByte(key, '/')
	if pos < 1 || len(key[pos+1:]) != 16 {
		return 0, errors.New("invalid persisted PFCP report identity")
	}
	seid, err := strconv.ParseUint(key[pos+1:], 16, 64)
	if err != nil || seid == 0 {
		return 0, fmt.Errorf("invalid persisted CP SEID in report identity")
	}
	return seid, nil
}
