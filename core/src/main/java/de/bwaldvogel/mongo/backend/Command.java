package de.bwaldvogel.mongo.backend;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import de.bwaldvogel.mongo.exception.NoSuchCommandException;

public enum Command {
    // User
    AGGREGATE("aggregate"),
    COUNT("count"),
    DISTINCT("distinct"),

    // Query and write operation
    DELETE("delete"),
    FIND("find"),
    FIND_AND_MODIFY("findAndModify"),
    GET_MORE("getMore"),
    INSERT("insert"),
    UPDATE("update"),

    // Replication
    HELLO("hello"),
    IS_MASTER("isMaster"),
    REPL_SET_GET_STATUS("replSetGetStatus", true),

    // Session
    END_SESSIONS("endSessions"),

    //  Administration
    CREATE("create"),
    CREATE_INDEXES("createIndexes"),
    DROP("drop"),
    DROP_DATABASE("dropDatabase"),
    DROP_INDEXES("dropIndexes"),
    KILL_CURSORS("killCursors"),
    LIST_COLLECTIONS("listCollections"),
    LIST_DATABASES("listDatabases", true),
    LIST_INDEXES("listIndexes"),
    RENAME_COLLECTION("renameCollection", true),

    // Diagnostic
    BUILD_INFO("buildInfo"),
    COLL_STATS("collStats"),
    CONNECTION_STATUS("connectionStatus"),
    DB_STATS("dbStats"),
    GET_CMD_LINE_OPTS("getCmdLineOpts", true),
    GET_LOG("getLog", true),
    GET_PARAMETER("getParameter", true),
    HOST_INFO("hostInfo"),
    PING("ping"),
    SERVER_STATUS("serverStatus"),
    VALIDATE("validate"),
    WHATS_MY_URI("whatsmyuri"),

    // internal use
    TRIGGER_INTERNAL_EXCEPTION("triggerInternalException");

    private final String name;
    private final boolean adminOnly;
    private static final Map<String, Command> LOOKUP;

    static {
        LOOKUP = Arrays.stream(Command.values())
            .collect(Collectors.toMap(
                c -> c.name.toLowerCase(Locale.ROOT),
                Function.identity()
            ));
    }

    Command(String name) {
        this(name, false);
    }

    Command(String name, boolean adminOnly) {
        this.name = name;
        this.adminOnly = adminOnly;
    }

    String getName() {
        return name;
    }

    boolean isAdminOnly() {
        return adminOnly;
    }

    public static Command parseString(String commandName) {
        Command command = LOOKUP.get(commandName.toLowerCase(Locale.ROOT));
        if (command == null) {
            throw new NoSuchCommandException(commandName);
        }
        return command;
    }
}
