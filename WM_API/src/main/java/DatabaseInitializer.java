import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

public class DatabaseInitializer {

    // la API usa la misma BD que Central (mismo volumen); la ruta se cambia con DB_PATH, igual que en Central
    private static final String DB_URL = "jdbc:sqlite:" +
            (System.getenv("DB_PATH") != null ? System.getenv("DB_PATH") : "riego_central.db");

    // abre una conexión nueva en cada consulta; busy_timeout hace que espere si la BD está ocupada en vez de fallar
    public static Connection conectar() throws SQLException {
        Connection con = DriverManager.getConnection(DB_URL);
        try (Statement st = con.createStatement()) {
            st.execute("PRAGMA busy_timeout = 5000;");
        }
        return con;
    }

    // crea solo las tablas propias de la API; las de estaciones, operarios y riegos las crea Central
    public static void crearTablasApi() {
        // alerta climática de una estación; está activa mientras no tenga fecha_fin
        String sqlAlertas = "CREATE TABLE IF NOT EXISTS alertas ("
                + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                + "id_estacion TEXT NOT NULL, "
                + "motivo TEXT NOT NULL CHECK(motivo IN ('HELADA', 'LLUVIA')), "
                + "temperatura REAL NOT NULL, "
                + "fecha_inicio TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
                + "fecha_fin TIMESTAMP"
                + ");";

        // último clima que ha medido WM_W para cada estación
        String sqlClima = "CREATE TABLE IF NOT EXISTS clima ("
                + "id_estacion TEXT PRIMARY KEY, "
                + "ciudad TEXT, "
                + "temperatura REAL NOT NULL, "
                + "descripcion TEXT, "
                + "lluvia INTEGER DEFAULT 0, "
                + "ultima_actualizacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
                + ");";

        // registro de auditoría: cuándo, desde dónde, quién, qué y con qué parámetros
        String sqlAuditoria = "CREATE TABLE IF NOT EXISTS auditoria ("
                + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                + "fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
                + "ip_origen TEXT, "
                + "actor TEXT, "
                + "accion TEXT NOT NULL, "
                + "descripcion TEXT"
                + ");";

        try (Connection con = conectar();
             Statement stmt = con.createStatement()) {
            stmt.execute(sqlAlertas);
            stmt.execute(sqlClima);
            stmt.execute(sqlAuditoria);
            System.out.println(" Tablas de la API creadas o ya existentes (alertas, clima, auditoria).");
        } catch (SQLException ex) {
            System.err.println("Error al crear las tablas de la API: " + ex.getMessage());
        }
    }
}
