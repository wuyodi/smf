package processor

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	smf_context "github.com/free5gc/smf/internal/context"
)

func TestPersistedPFCPSEID(t *testing.T) {
	for _, key := range []string{"", "upf/vip/0000000000000000", "upf/vip/123", "upf/vip/gggggggggggggggg"} {
		_, err := persistedPFCPSEID(key)
		require.Error(t, err, key)
	}
	id, err := persistedPFCPSEID("10.1.0.8/10.1.0.32/ffffffffffffffff")
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), id)
}

func TestReservePersistedPFCPSEIDsMongo(t *testing.T) {
	uri := os.Getenv("SMF_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("SMF_TEST_MONGO_URI is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer client.Disconnect(context.Background())
	db := client.Database("smf_seid_reservation_test")
	defer db.Drop(context.Background())
	collection := db.Collection(smContextCollection)
	_, err = collection.InsertMany(ctx, []any{
		bson.M{"_id": "old", "takeoverSet": "test-set", "reportFSEIDs": bson.A{"upf/vip/0000000000000040"}},
		// An interrupted takeover has not replaced the older payload yet.
		bson.M{"_id": "pending", "takeoverSet": "test-set", "takeoverPhase": "sending", "reportFSEIDs": bson.A{"upf/vip/0000000000000041"}},
		bson.M{"_id": "unrelated", "takeoverSet": "another-set", "reportFSEIDs": bson.A{"invalid"}},
	})
	require.NoError(t, err)
	p := &Processor{smContextStore: &mongoSMContextStore{collection: collection}, takeoverSet: "test-set"}
	require.NoError(t, p.ReservePersistedPFCPSEIDs(ctx))
	require.Greater(t, smf_context.AllocateLocalSEID(), uint64(65))
	_, err = collection.InsertOne(ctx, bson.M{"_id": "bad", "takeoverSet": "test-set", "reportFSEIDs": bson.A{"invalid"}})
	require.NoError(t, err)
	require.Error(t, p.ReservePersistedPFCPSEIDs(ctx))
}
