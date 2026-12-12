package maintenance;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.util.StructLikeWrapper;
import studio.Flags;

/**
 * Keeps studio.game_events healthy while the Iceberg sink commits into it:
 * fewer, bigger files, a short snapshot history, compact manifests.
 *
 * quest runs it as: -catalog http://localhost:30181/catalog -warehouse lake
 * -table studio.game_events, several times while the sink is busy and once
 * after it went idle.
 */
public class TableMaintenance {
    /** Files smaller than this count as small. */
    static final long SMALL_FILE_BYTES = 32L * 1024 * 1024;

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        try (RESTCatalog catalog = new RESTCatalog()) {
            // The catalog tells the job where the files are and signs its
            // S3 requests (Lakekeeper's remote signing), so no keys here.
            catalog.initialize("lake", Map.of(
                    "uri", flags.string("catalog", "http://localhost:30181/catalog"),
                    "warehouse", flags.string("warehouse", "lake")));
            Table table = catalog.loadTable(TableIdentifier.parse(flags.string("table", "studio.game_events")));

            compactSmallFiles(table);
            expireSnapshots(table);
            rewriteManifests(table);
        }
    }

    /** Replaces each partition's small files with one file holding the same rows. */
    static void compactSmallFiles(Table table) {
        Snapshot base = table.currentSnapshot();
        if (base == null) {
            return; // nothing committed yet
        }
        Map<StructLikeWrapper, List<DataFile>> groups = Files.smallFilesByPartition(table, base, SMALL_FILE_BYTES);
        System.out.printf("%d partition(s) with small files%n", groups.size());

        // TODO(L10-2): for every partition with two or more small files:
        //   read their rows (Files.readAll), write them into one new file
        //   (Files.writeOne), and commit a rewrite that deletes the old files
        //   and adds the new one. The sink commits at the same time: what must
        //   the rewrite check against, so it never deletes rows the snapshot
        //   you read did not have?
    }

    /** Keeps the snapshot history short. */
    static void expireSnapshots(Table table) {
        // TODO(L10-2): keep the 5 newest snapshots and expire the rest.
    }

    /** Merges the many small manifests that frequent commits leave behind. */
    static void rewriteManifests(Table table) {
        // TODO(L10-2): rewrite the table's manifests.
    }

    // Keeps the compiler quiet until the TODOs use these.
    @SuppressWarnings("unused")
    private static final Class<?>[] USED_LATER = {Record.class};
}
