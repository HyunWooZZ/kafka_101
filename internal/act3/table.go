// Package act3 grades Act 3's quests: it reads Iceberg tables through the
// lab's REST catalog (Lakekeeper) and compares them with the ledger.
package act3

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	// Registers the s3:// scheme.
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
)

// Lab addresses (k8s/lakekeeper.yaml, k8s/rustfs.yaml).
const (
	CatalogURI = "http://localhost:30181/catalog"
	Warehouse  = "lake"
	S3Endpoint = "http://localhost:30900"
	S3Key      = "quest"
	S3Secret   = "questquest"
)

// Open connects to the lab's catalog. Lakekeeper hands clients the
// in-cluster endpoint http://rustfs:9000 and asks them to sign requests
// remotely; quest runs on the host, so it reads the files itself with the
// lab's keys at localhost:30900.
func Open(ctx context.Context) (*rest.Catalog, error) {
	return rest.NewCatalog(ctx, "lake", CatalogURI,
		rest.WithWarehouseLocation(Warehouse),
		rest.WithAdditionalProps(s3Props))
}

// Ident turns "studio.game_events" into a table identifier.
func Ident(name string) table.Identifier {
	return table.Identifier(strings.Split(name, "."))
}

// s3Props are the lab's S3 settings for clients on this machine.
var s3Props = iceberg.Properties{
	"s3.endpoint":                 S3Endpoint,
	"s3.access-key-id":            S3Key,
	"s3.secret-access-key":        S3Secret,
	"s3.region":                   "us-east-1",
	"s3.force-virtual-addressing": "false",
	"s3.remote-signing-enabled":   "false",
}

// Load loads a table and reads its files with s3Props: the settings the
// catalog returns with a table would otherwise win.
func Load(ctx context.Context, cat *rest.Catalog, name string) (*table.Table, error) {
	tbl, err := cat.LoadTable(ctx, Ident(name))
	if err != nil {
		return nil, err
	}
	fs := func(ctx context.Context) (icebergio.IO, error) {
		return icebergio.LoadFS(ctx, s3Props, tbl.Location())
	}
	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), fs, cat), nil
}

// ErrNoTable reports a table that does not exist yet.
var ErrNoTable = errors.New("no such table")

// Column reads one string column of every row of a table.
func Column(ctx context.Context, cat *rest.Catalog, name, column string) ([]string, error) {
	tbl, err := Load(ctx, cat, name)
	if noTable(err) {
		return nil, ErrNoTable
	}
	if err != nil {
		return nil, err
	}
	at, err := tbl.Scan(table.WithSelectedFields(column)).ToArrowTable(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", name, err)
	}
	defer at.Release()
	var out []string
	idx := at.Schema().FieldIndices(column)
	if len(idx) == 0 {
		return nil, fmt.Errorf("%s has no column %s", name, column)
	}
	for _, chunk := range at.Column(idx[0]).Data().Chunks() {
		switch c := chunk.(type) {
		case *array.String:
			for i := 0; i < c.Len(); i++ {
				out = append(out, c.Value(i))
			}
		case *array.LargeString:
			for i := 0; i < c.Len(); i++ {
				out = append(out, c.Value(i))
			}
		default:
			return nil, fmt.Errorf("%s.%s is %s, want a string", name, column, chunk.DataType())
		}
	}
	return out, nil
}

// ResetTable drops a table and its files if it exists, and makes sure its
// namespace exists, so a quest starts from no table at all.
func ResetTable(ctx context.Context, cat *rest.Catalog, name string) error {
	id := Ident(name)
	if len(id) < 2 {
		return fmt.Errorf("table %q needs a namespace, like studio.%s", name, name)
	}
	ns := id[:len(id)-1]
	ok, err := cat.CheckNamespaceExists(ctx, ns)
	if err != nil {
		return err
	}
	if !ok {
		if err := cat.CreateNamespace(ctx, ns, nil); err != nil {
			return err
		}
	}
	if err := cat.PurgeTable(ctx, id); err != nil && !noTable(err) {
		return err
	}
	return nil
}

// noTable reports an error that means the table does not exist. Lakekeeper
// answers a table it never had, or one just purged, with a
// NoSuchTableException that iceberg-go does not always map to
// catalog.ErrNoSuchTable.
func noTable(err error) bool {
	return err != nil && (errors.Is(err, catalog.ErrNoSuchTable) || strings.Contains(err.Error(), "NoSuchTable"))
}
