package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractBackendTest.assertMongoWriteException;
import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.DuplicateKeyException;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;

abstract class IndexManagementTests {

    abstract MongoCollection<Document> collection();

    abstract MongoDatabase database();

    @Test
    void testCreateIndexes() {
        collection().createIndex(new Document("n", 1));
        collection().createIndex(new Document("b", 1));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {n: 1}").append("name", "n_1").append("v", 2),
                json("key: {b: 1}").append("name", "b_1").append("v", 2)
            );
    }

    @Test
    void testCreateIndexesWithoutNamespace() {
        collection().insertOne(json("_id: 1, b: 1"));

        Document result = database().runCommand(json("createIndexes: 'testcoll', indexes: [{key: {b: 1}, name: 'b_1'}]"));
        assertThat(result.getDouble("ok")).isEqualTo(1.0);

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {b: 1}").append("name", "b_1").append("v", 2)
            );
    }

    @Test
    void testCreateSecondPrimaryKeyIndex() {
        collection().insertOne(json("_id: 1, b: 1"));

        Document result = database().runCommand(json("createIndexes: 'testcoll', indexes: [{key: {_id: 1}, name: '_id_1'}]"));
        assertThat(result.getDouble("ok")).isEqualTo(1.0);

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2)
            );

        database().drop();
    }

    @Test
    void testCreateIndexOnNonExistingDatabase() {
        database().drop();

        Document result = database().runCommand(json("createIndexes: 'sometable', indexes: [{key: {_id: 1}, name: '_id_1'}]"));
        assertThat(result.getDouble("ok")).isEqualTo(1.0);

        database().drop();
    }

    @Test
    void testDropAndRecreateIndex() {
        collection().createIndex(new Document("n", 1));
        collection().createIndex(new Document("b", 1));
        collection().createIndex(new Document("c", 1), new IndexOptions().unique(true));

        collection().dropIndex(new Document("n", 1));

        collection().insertOne(json("_id: 1, c: 10"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().dropIndex(new Document("n", 1)))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 27 (IndexNotFound): 'can't find index with key: { n: 1 }'");

        assertMongoWriteException(() -> collection().insertOne(json("_id: 2, c: 10")),
            11000, "E11000 duplicate key error collection: testdb.testcoll index: c_1 dup key: { c: 10 }");

        collection().dropIndex(new Document("c", 1));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().dropIndex(new Document("c", 1)))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 27 (IndexNotFound): 'can't find index with key: { c: 1 }'");

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {b: 1}").append("name", "b_1").append("v", 2)
            );

        collection().insertOne(json("_id: 2, c: 10"));

        assertThatExceptionOfType(DuplicateKeyException.class)
            .isThrownBy(() -> collection().createIndex(new Document("c", 1), new IndexOptions().unique(true)))
            .withMessageMatching("Write failed with error code 11000 and error message " +
                "'Index build failed: [0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}: " +
                "Collection testdb\\.testcoll \\( [0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12} \\) :: caused by :: " +
                "E11000 duplicate key error collection: testdb\\.testcoll index: c_1 dup key: .+(\n.+)?'");

        collection().deleteOne(json("_id: 1"));
        collection().createIndex(new Document("c", 1), new IndexOptions().unique(true));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {b: 1}").append("name", "b_1").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("unique", true).append("v", 2)
            );
    }

    @Test
    void testDropIndexes() {
        collection().insertOne(json("_id: 1, c: 10"));

        collection().createIndex(new Document("c", 1), new IndexOptions().unique(true));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("unique", true).append("v", 2)
            );

        collection().dropIndexes();

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2)
            );

        collection().dropIndexes();
        collection().drop();
        collection().dropIndexes();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/184
    @Test
    void testDropIndexByName() {
        collection().insertOne(json("_id: 1, c: 10"));

        String indexName = collection().createIndex(new Document("c", 1), new IndexOptions().unique(true));

        assertThat(collection().listIndexes()).hasSize(2);

        collection().dropIndex(indexName);

        assertThat(collection().listIndexes()).hasSize(1);

        collection().insertOne(json("_id: 2, c: 10"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().dropIndex(indexName))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 27 (IndexNotFound): 'index not found with name [c_1]'");
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/184
    @Test
    void testDropIndexWithNullName() {
        collection().insertOne(json("_id: 1, c: 10"));

        assertThatExceptionOfType(IllegalArgumentException.class)
            .isThrownBy(() -> collection().dropIndex((String) null))
            .withMessage("indexName can not be null");
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/171
    @Test
    void testDropByKeyAffectsOnlyTargetCollection() {
        collection().insertOne(json("_id: 1, c: 10"));

        MongoCollection<Document> otherCollection = database().getCollection("other");
        otherCollection.insertOne(json("_id: 1, c: 10"));

        collection().createIndex(new Document("c", 1));
        otherCollection.createIndex(new Document("c", 1));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );

        collection().dropIndex(json("c: 1"));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/246
    @Test
    void testDropByNameAffectsOnlyTargetCollection() {
        collection().insertOne(json("_id: 1, c: 10"));

        MongoCollection<Document> otherCollection = database().getCollection("other");
        otherCollection.insertOne(json("_id: 1, c: 10"));

        String indexName = collection().createIndex(new Document("c", 1));
        otherCollection.createIndex(new Document("c", 1));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );

        collection().dropIndex(indexName);

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/247
    @Test
    void testDropWithWildcardAffectsOnlyTargetCollection() {
        collection().insertOne(json("_id: 1, c: 10, d:1"));

        MongoCollection<Document> otherCollection = database().getCollection("other");
        otherCollection.insertOne(json("_id: 1, c: 10"));

        collection().createIndex(new Document("c", 1));
        collection().createIndex(new Document("d", 1));
        otherCollection.createIndex(new Document("c", 1));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2),
                json("key: {d: 1}").append("name", "d_1").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );

        collection().dropIndex("*");

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2)
            );

        assertThat(otherCollection.listIndexes())
            .containsExactlyInAnyOrder(
                json("key: {_id: 1}").append("name", "_id_").append("v", 2),
                json("key: {c: 1}").append("name", "c_1").append("v", 2)
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/107
    @Test
    void testDropDatabaseAfterAddingIndexMultipleTimes() {
        collection().insertOne(json("_id: 1, a: 10"));
        for (int i = 0; i < 3; i++) {
            collection().createIndex(json("a: 1"), new IndexOptions().unique(true));
        }
        database().drop();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/107
    @Test
    void testAddIndexAgainWithDifferentOptions() {
        collection().insertOne(json("_id: 1, a: 10"));
        collection().createIndex(json("a: 1"), new IndexOptions().unique(true));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().createIndex(json("a: 1"), new IndexOptions().unique(true).sparse(true)))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 86 (IndexKeySpecsConflict): " +
                "'An existing index has the same name as the requested index. " +
                "When index names are not specified, they are auto generated and can cause conflicts. " +
                "Please refer to our documentation. " +
                "Requested index: { v: 2, unique: true, key: { a: 1 }, name: \"a_1\", sparse: true }, " +
                "existing index: { v: 2, unique: true, key: { a: 1 }, name: \"a_1\" }'");
    }

    @Test
    void testListIndexesOnMissingCollection() {
        assertThat(collection().listIndexes()).isEmpty();
    }

    @Test
    void testListIndexes() {
        collection().insertOne(json("_id: 1"));
        MongoCollection<Document> other = database().getCollection("other");
        other.insertOne(json("_id: 1"));

        collection().createIndex(json("bla: 1"));

        collection().createIndex(new Document("a", 1), new IndexOptions().unique(true));
        collection().createIndex(new Document("a", 1).append("b", -1.0), new IndexOptions().unique(true));

        assertThat(collection().listIndexes())
            .containsExactlyInAnyOrder(
                json("name: '_id_', key: {_id: 1}, v: 2"),
                json("name: 'bla_1', key: {bla: 1}, v: 2"),
                json("name: 'a_1', key: {a: 1}, unique: true, v: 2"),
                json("name: 'a_1_b_-1', key: {a: 1, b: -1.0}, unique: true, v: 2")
            );

        assertThat(other.listIndexes())
            .containsExactly(json("name: '_id_', key: {_id: 1}, v: 2"));
    }

}
