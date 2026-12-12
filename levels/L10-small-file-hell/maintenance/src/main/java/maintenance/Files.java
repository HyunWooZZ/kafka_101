package maintenance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.StructLikeWrapper;

/**
 * Given helpers for reading and writing a table's data files. The interesting
 * part, what to commit and when, is in TableMaintenance.
 */
final class Files {
    private Files() {}

    /** The live data files of a snapshot smaller than maxBytes, grouped by partition. */
    static Map<StructLikeWrapper, List<DataFile>> smallFilesByPartition(Table table, Snapshot snapshot, long maxBytes) {
        Map<StructLikeWrapper, List<DataFile>> groups = new LinkedHashMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (FileScanTask task : tasks) {
                DataFile file = task.file();
                if (file.fileSizeInBytes() >= maxBytes) {
                    continue;
                }
                StructLikeWrapper key = StructLikeWrapper.forType(table.spec().partitionType()).set(file.partition());
                groups.computeIfAbsent(key, k -> new ArrayList<>()).add(file);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return groups;
    }

    /** Every row of the given data files. */
    static List<Record> readAll(Table table, List<DataFile> files) {
        List<Record> rows = new ArrayList<>();
        for (DataFile file : files) {
            try (CloseableIterable<Record> it = Parquet.read(table.io().newInputFile(file.location()))
                    .project(table.schema())
                    .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(table.schema(), fileSchema))
                    .build()) {
                for (Record r : it) {
                    rows.add(r.copy());
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return rows;
    }

    /** Writes rows of one partition into a new Parquet data file; nothing is committed. */
    static DataFile writeOne(Table table, StructLike partition, List<Record> rows) {
        OutputFileFactory names = OutputFileFactory.builderFor(table, 1, System.nanoTime())
                .format(FileFormat.PARQUET).build();
        EncryptedOutputFile out = names.newOutputFile(table.spec(), partition);
        DataWriter<Record> writer = new GenericFileWriterFactory.Builder(table)
                .dataFileFormat(FileFormat.PARQUET).build()
                .newDataWriter(out, table.spec(), partition);
        try (writer) {
            for (Record r : rows) {
                writer.write(r);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return writer.toDataFile();
    }
}
