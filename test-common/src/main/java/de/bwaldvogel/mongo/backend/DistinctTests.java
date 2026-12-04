package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;

import java.util.List;
import java.util.UUID;

import org.bson.Document;
import org.bson.UuidRepresentation;
import org.junit.jupiter.api.Test;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;

abstract class DistinctTests {

    abstract MongoCollection<Document> collection();

    abstract MongoDatabase database();

    abstract ConnectionString connectionString();

    @Test
    void testScalarValuesAndFilter() {
        collection().insertOne(json("_id: 1, n: null"));
        collection().insertOne(json("_id: 2, n: 3"));
        collection().insertOne(json("_id: 3, n: 1"));
        collection().insertOne(json("_id: 4, n: 2"));
        collection().insertOne(json("_id: 5, n: 1.0"));
        collection().insertOne(json("_id: 6, n: 1"));
        collection().insertOne(json("_id: 7, n: -0.0"));
        collection().insertOne(json("_id: 8, n: 0"));

        assertThat(collection().distinct("n", Integer.class))
            .containsExactly(null, 0, 1, 2, 3);

        assertThat(collection().distinct("n", json("n: {$gt: 1}"), Integer.class))
            .containsExactly(2, 3);

        assertThat(collection().distinct("foobar", String.class)).isEmpty();

        assertThat(collection().distinct("_id", Integer.class))
            .hasSize((int) collection().countDocuments());
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/44
    @Test
    void testLegacyUuids() {
        MongoClientSettings legacyUuidSettings = MongoClientSettings.builder()
            .applyConnectionString(connectionString())
            .uuidRepresentation(UuidRepresentation.JAVA_LEGACY)
            .build();
        try (MongoClient clientWithLegacyUuid = MongoClients.create(legacyUuidSettings)) {
            MongoCollection<Document> collectionWithLegacyUuid = clientWithLegacyUuid
                .getDatabase(collection().getNamespace().getDatabaseName())
                .getCollection(collection().getNamespace().getCollectionName());

            collectionWithLegacyUuid.insertOne(json("_id: 1, n: null"));
            collectionWithLegacyUuid.insertOne(json("_id: 2").append("n", new UUID(0, 1)));
            collectionWithLegacyUuid.insertOne(json("_id: 3").append("n", new UUID(1, 0)));
            collectionWithLegacyUuid.insertOne(json("_id: 4").append("n", new UUID(0, 2)));
            collectionWithLegacyUuid.insertOne(json("_id: 5").append("n", new UUID(1, 1)));
            collectionWithLegacyUuid.insertOne(json("_id: 6").append("n", new UUID(1, 0)));

            assertThat(collectionWithLegacyUuid.distinct("n", UUID.class))
                .containsExactly(
                    null,
                    new UUID(0, 1),
                    new UUID(0, 2),
                    new UUID(1, 0),
                    new UUID(1, 1)
                );
        }
    }

    @Test
    void testUuids() {
        collection().insertOne(json("_id: 1, n: null"));
        collection().insertOne(json("_id: 2").append("n", new UUID(0, 1)));
        collection().insertOne(json("_id: 3").append("n", new UUID(1, 0)));
        collection().insertOne(json("_id: 4").append("n", new UUID(0, 2)));
        collection().insertOne(json("_id: 5").append("n", new UUID(1, 1)));
        collection().insertOne(json("_id: 6").append("n", new UUID(1, 0)));

        assertThat(collection().distinct("n", UUID.class))
            .containsExactly(
                null,
                new UUID(0, 1),
                new UUID(0, 2),
                new UUID(1, 0),
                new UUID(1, 1)
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/70
    @Test
    void testArrayField() {
        collection().insertOne(json("_id: 1, n: null"));
        collection().insertOne(json("_id: 2").append("n", List.of(1, 2, 3)));
        collection().insertOne(json("_id: 3").append("n", List.of(3, 4, 5)));
        collection().insertOne(json("_id: 4").append("n", 6));

        assertThat(collection().distinct("n", Integer.class))
            .containsExactly(null, 1, 2, 3, 4, 5, 6);
    }

    @Test
    void testFieldInDocumentArray() {
        collection().insertOne(json("_id: 1, n: null"));
        collection().insertOne(json("_id: 2, n: [{item: 1}, {item: 2}]"));
        collection().insertOne(json("_id: 3, n: {item: 3}"));
        collection().insertOne(json("_id: 4, n: {item: [4, 5]}"));
        collection().insertOne(json("_id: 5, n: {}"));

        assertThat(collection().distinct("n.item", Integer.class))
            .containsExactly(1, 2, 3, 4, 5);
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/178
    @Test
    void testMissingCollection() {
        MongoCollection<Document> missingCollection = database().getCollection("does-not-exist");

        assertThat(missingCollection.distinct("x", Integer.class)).isEmpty();
    }

    @Test
    void testDotNotation() {
        collection().insertOne(json("a: {b: 1}"));
        collection().insertOne(json("a: {b: 1}"));
        collection().insertOne(json("a: {b: 1}"));
        collection().insertOne(json("a: {b: 2}"));
        collection().insertOne(json("a: {b: 3}"));
        collection().insertOne(json("a: {b: null}"));
        collection().insertOne(json("a: null"));

        assertThat(collection().distinct("a.b", Integer.class))
            .containsExactly(null, 1, 2, 3);

        assertThat(collection().distinct("a.c", Integer.class)).isEmpty();
    }

    @Test
    void testEmbeddedDocuments() {
        collection().insertOne(json("_id:  1, a: {b: 1, c: 0}"));
        collection().insertOne(json("_id:  2, a: {b: null}"));
        collection().insertOne(json("_id:  3, a: {b: 1, c: null}"));
        collection().insertOne(json("_id:  4, a: {b: 1.0, c: 0}"));
        collection().insertOne(json("_id:  5, a: {b: 1.0, c: 0.0}"));
        collection().insertOne(json("_id:  6, a: {b: 1.0, c: null}"));
        collection().insertOne(json("_id:  7, a: {b: {c: 1.0}}"));
        collection().insertOne(json("_id:  8, a: {c: 0, b: 1.0}"));
        collection().insertOne(json("_id:  9, a: {c: 0, b: null}"));
        collection().insertOne(json("_id: 10, a: {b: 1}"));
        collection().insertOne(json("_id: 11, a: {b: {c: 0.0}}"));
        collection().insertOne(json("_id: 12"));
        collection().insertOne(json("_id: 13, a: {c: 0}"));
        collection().insertOne(json("_id: 14, a: {c: null}"));
        collection().insertOne(json("_id: 15, a: null"));

        assertThat(collection().distinct("a", Document.class))
            .containsExactlyInAnyOrder(
                json("b: 1, c: 0"),
                json("b: null"),
                json("b: 1, c: null"),
                json("b: {c: 1.0}"),
                json("b: 1.0, c: 0"),
                json("b: null, c: 0"),
                json("b: 1"),
                json("b: {c: 0.0}"),
                json("c: 0"),
                json("c: null"),
                null
            );
    }

}
