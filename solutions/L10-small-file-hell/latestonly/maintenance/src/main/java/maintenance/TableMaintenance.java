// Wrong variant for CI: compacts only the newest partition, which is
// enough until late events land in old partitions (L10-4).
package maintenance;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.util.SnapshotUtil;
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

    /** Snapshots to keep for time travel and for queries that are still reading them. */
    static final int KEEP_SNAPSHOTS = 5;

    /** The sink writes the Kafka offsets it has committed into its snapshots' summaries, under this prefix. */
    static final String SINK_OFFSETS = "kafka.connect.offsets.";

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        try (RESTCatalog catalog = new RESTCatalog()) {
            // The catalog tells the job where the files are and signs its
            // S3 requests (Lakekeeper's remote signing), so no keys here.
            catalog.initialize("lake", Map.of(
                    "uri", flags.string("catalog", "http://localhost:30181/catalog"),
                    "warehouse", flags.string("warehouse", "lake")));
            Table table = catalog.loadTable(TableIdentifier.parse(flags.string("table", "studio.game_events")));

            // Only a compaction leaves manifests worth merging: a run that
            // found nothing to do adds no snapshot of its own.
            if (compactSmallFiles(table)) {
                rewriteManifests(table);
            }
            expireSnapshots(table);
        }
    }

    /**
     * Replaces each partition's small files with one file holding the same
     * rows. Returns whether there was anything to compact.
     */
    static boolean compactSmallFiles(Table table) {
        Snapshot base = table.currentSnapshot();
        if (base == null) {
            return false; // nothing committed yet
        }
        Map<StructLikeWrapper, List<DataFile>> groups = Files.smallFilesByPartition(table, base, SMALL_FILE_BYTES);
        System.out.printf("%d partition(s) with small files%n", groups.size());

        boolean compactedAny = false;
        // Every partition, not only today's: offline clients and late events
        // land in old partitions too.
        // Only one partition, the last one the scan listed, as if only today's changed.
        Map.Entry<StructLikeWrapper, List<DataFile>> newest = null;
        for (Map.Entry<StructLikeWrapper, List<DataFile>> g : groups.entrySet()) {
            newest = g;
        }
        for (Map.Entry<StructLikeWrapper, List<DataFile>> group : newest == null ? List.<Map.Entry<StructLikeWrapper, List<DataFile>>>of() : List.of(newest)) {
            List<DataFile> files = group.getValue();
            if (files.size() < 2) {
                continue;
            }
            List<Record> rows = Files.readAll(table, files);
            DataFile compacted = Files.writeOne(table, group.getKey().get(), rows);

            // One commit per partition: a conflict costs one partition's work.
            // validateFromSnapshot makes Iceberg check that none of the files
            // we read was deleted since `base`; the sink only appends, so its
            // concurrent commits do not conflict, and Iceberg re-applies the
            // rewrite on top of them (commit.retry.num-retries).
            RewriteFiles rewrite = table.newRewrite().validateFromSnapshot(base.snapshotId());
            files.forEach(rewrite::deleteFile);
            rewrite.addFile(compacted);
            rewrite.commit();
            System.out.printf("compacted %d files (%d rows) into 1%n", files.size(), rows.size());
            compactedAny = true;
        }
        return compactedAny;
    }

    /** Keeps the snapshot history short, but never forgets how far the sink has come. */
    static void expireSnapshots(Table table) {
        table.expireSnapshots()
                .expireOlderThan(System.currentTimeMillis())
                .retainLast(Math.max(KEEP_SNAPSHOTS, snapshotsBackToSinkOffsets(table)))
                .commit();
    }

    /**
     * How many of the newest snapshots reach back to the sink's last commit
     * (0 if it has none). After a restart the sink looks for its offsets in the
     * table's history, newest snapshot first. Compaction commits snapshots too,
     * one per partition, so "the last five" may hold none of the sink's: expire
     * its last one, and the sink can commit files a second time.
     */
    static int snapshotsBackToSinkOffsets(Table table) {
        int n = 0;
        for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
            n++;
            if (snapshot.summary().keySet().stream().anyMatch(key -> key.startsWith(SINK_OFFSETS))) {
                return n;
            }
        }
        return 0;
    }

    /**
     * Merges the many small manifests that frequent commits leave behind into
     * one per partition, so a query for one day opens one manifest. Without
     * clusterBy, Iceberg rewrites nothing and still commits a snapshot.
     */
    static void rewriteManifests(Table table) {
        table.rewriteManifests()
                .clusterBy(file -> file.partition().get(0, Integer.class)) // day(event_time)
                .commit();
    }
}
