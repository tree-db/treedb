package commitlog

import (
	"errors"
	"testing"
)

func TestCatalogCollectionBalanceProfilePayloadValidation(t *testing.T) {
	for profile := uint8(0); profile <= catalogCollectionBalanceProfileMax; profile++ {
		raw, err := EncodeCatalogCollectionBalanceProfilePayload(CatalogCollectionBalanceProfilePayload{
			Collection:     "orders",
			BalanceProfile: profile,
		})
		if err != nil {
			t.Fatalf("encode valid profile %d: %v", profile, err)
		}
		got, err := DecodeCatalogCollectionBalanceProfilePayload(raw)
		if err != nil {
			t.Fatalf("decode valid profile %d: %v", profile, err)
		}
		if got.Collection != "orders" || got.BalanceProfile != profile {
			t.Fatalf("round-trip profile %d got %+v", profile, got)
		}
	}

	if _, err := EncodeCatalogCollectionBalanceProfilePayload(CatalogCollectionBalanceProfilePayload{
		Collection:     "orders",
		BalanceProfile: catalogCollectionBalanceProfileMax + 1,
	}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("encode invalid profile err = %v, want ErrCorrupt", err)
	}

	corrupt, err := EncodeCatalogCollectionBalanceProfilePayload(CatalogCollectionBalanceProfilePayload{
		Collection:     "orders",
		BalanceProfile: 0,
	})
	if err != nil {
		t.Fatalf("encode base payload: %v", err)
	}
	corrupt[2] = catalogCollectionBalanceProfileMax + 1
	if _, err := DecodeCatalogCollectionBalanceProfilePayload(corrupt); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decode invalid profile err = %v, want ErrCorrupt", err)
	}
}
