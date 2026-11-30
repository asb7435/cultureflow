import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.nio.file.Files;
import java.nio.file.Path;

public class CatalogOnlineBackup {

    public static void main(String[] args)
        throws Exception {

        if (args.length != 2) {
            throw new IllegalArgumentException(
                "Expected source and destination"
            );
        }

        Path source = Path.of(args[0]);
        Path destination = Path.of(args[1]);

        if (!Files.isRegularFile(source)) {
            throw new IllegalStateException(
                "SOURCE_DATABASE_NOT_FOUND"
            );
        }

        if (Files.exists(destination)) {
            throw new IllegalStateException(
                "BACKUP_DESTINATION_EXISTS"
            );
        }

        Class.forName("org.sqlite.JDBC");

        String url =
            "jdbc:sqlite:"
            + source.toUri().toASCIIString()
            + "?mode=ro";

        try (
            Connection connection =
                DriverManager.getConnection(url);

            Statement statement =
                connection.createStatement()
        ) {

            statement.execute(
                "PRAGMA busy_timeout=30000"
            );

            try (
                ResultSet result =
                    statement.executeQuery(
                        "SELECT sqlite_version()"
                    )
            ) {
                if (result.next()) {
                    System.out.println(
                        "SQLITE_VERSION: "
                        + result.getString(1)
                    );
                }
            }

            try (
                ResultSet result =
                    statement.executeQuery(
                        "PRAGMA journal_mode"
                    )
            ) {
                if (result.next()) {
                    System.out.println(
                        "SOURCE_JOURNAL_MODE: "
                        + result.getString(1)
                    );
                }
            }

            String escaped =
                destination.toString()
                    .replace("'", "''");

            statement.execute(
                "VACUUM INTO '" + escaped + "'"
            );
        }

        if (
            !Files.isRegularFile(destination)
            || Files.size(destination) == 0
        ) {
            throw new IllegalStateException(
                "BACKUP_NOT_CREATED"
            );
        }

        System.out.println(
            "BACKUP_BYTES: "
            + Files.size(destination)
        );

        System.out.println(
            "[SUCCESS] JDBC online backup"
        );
    }
}
