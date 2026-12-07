package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;

import java.util.concurrent.TimeUnit;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;

abstract class CountTests {

    abstract MongoCollection<Document> collection();

    abstract MongoDatabase database();

    @Test
    void testCountCommand() {
        String collectionName = collection().getNamespace().getCollectionName();

        assertThat(database().runCommand(new Document("count", collectionName)))
            .isEqualTo(json("ok: 1.0, n: 0"));

        collection().insertOne(json("_id: 1"));
        collection().insertOne(json("_id: 2"));
        collection().insertOne(json("_id: 3"));

        assertThat(database().runCommand(new Document("count", collectionName).append("query", json("_id: 2"))))
            .isEqualTo(json("ok: 1.0, n: 1"));

        assertThat(database().runCommand(new Document("count", collectionName).append("query", json(""))))
            .isEqualTo(json("ok: 1.0, n: 3"));

        assertThat(database().runCommand(new Document("count", collectionName).append("query", json("_id: 4"))))
            .isEqualTo(json("ok: 1.0, n: 0"));

        assertThat(database().runCommand(new Document("count", collectionName).append("maxTimeMS", 5000)))
            .isEqualTo(json("ok: 1.0, n: 3"));
    }

    @Test
    void testCountDocumentsWithNearestReadPreference() {
        assertThat(collection().withReadPreference(ReadPreference.nearest()).countDocuments()).isZero();
    }

    @Test
    @SuppressWarnings("deprecation")
    void testCountDocumentsWithFilter() {
        collection().insertOne(json("n:1"));
        collection().insertOne(json("n:2"));
        collection().insertOne(json("n:2"));
        assertThat(collection().countDocuments(json("n:2"))).isEqualTo(2);
    }

    @Test
    @SuppressWarnings("deprecation")
    void testCountDocumentsWithSkipAndLimit() {
        collection().insertOne(json("x: 1"));
        collection().insertOne(json("x: 1"));
        collection().insertOne(json("x: 2"));
        collection().insertOne(json("x: 1"));
        collection().insertOne(json("x: 2"));
        collection().insertOne(json("x: 1"));

        assertThat(collection().countDocuments(json("x: 1"), new CountOptions().skip(4).limit(2))).isEqualTo(0);
        assertThat(collection().countDocuments(json("x: 1"), new CountOptions().limit(3))).isEqualTo(3);
        assertThat(collection().countDocuments(json("x: 1"), new CountOptions().limit(10))).isEqualTo(4);
        assertThat(collection().countDocuments(json("x: 1"), new CountOptions().skip(1))).isEqualTo(3);
    }

    @Test
    void testCountDocumentsOnMissingCollection() {
        assertThat(collection().countDocuments()).isZero();
    }

    @Test
    void testCountDocumentsWithQuery() {
        collection().insertOne(json("n:1"));
        collection().insertOne(json("n:2"));
        collection().insertOne(json("n:2"));
        assertThat(collection().countDocuments(json("n:2"))).isEqualTo(2);
    }

    @Test
    void testEstimatedDocumentCount() {
        assertThat(collection().estimatedDocumentCount()).isEqualTo(0);
        collection().insertOne(json("n:1"));
        collection().insertOne(json("n:2"));
        collection().insertOne(json("n:2"));
        assertThat(collection().estimatedDocumentCount()).isEqualTo(3);
        assertThat(collection().estimatedDocumentCount(new EstimatedDocumentCountOptions().maxTime(1, TimeUnit.SECONDS))).isEqualTo(3);
    }

    @Test
    void testDeleteDecrementsCount() {
        collection().insertOne(json("key: 'value'"));
        assertThat(collection().countDocuments()).isEqualTo(1);
        collection().deleteOne(json(""));
        assertThat(collection().countDocuments()).isZero();
    }

    @Test
    void testInsertIncrementsCount() {
        assertThat(collection().countDocuments()).isZero();
        collection().insertOne(json("key: 'value'"));
        assertThat(collection().countDocuments()).isEqualTo(1);
    }

    @Test
    void testCountDocumentsById() {
        for (int i = 0; i < 100; i++) {
            collection().insertOne(json(""));
        }
        assertThat(collection().countDocuments()).isEqualTo(100);

        Document obj = json("_id: 1");
        assertThat(collection().countDocuments(obj)).isEqualTo(0);
        collection().insertOne(obj);
        assertThat(collection().countDocuments(obj)).isEqualTo(1);
    }

    @Test
    void testLimitWithEmptyFilter() {
        for (int i = 0; i < 5; i++) {
            collection().insertOne(json(""));
        }
        assertThat(collection().countDocuments(json(""), new CountOptions().limit(1))).isEqualTo(1);
        assertThat(collection().countDocuments(json(""), new CountOptions().limit(-1))).isEqualTo(5);
        assertThat(collection().countDocuments(json(""))).isEqualTo(5);
    }

    @Test
    void testLimitWithEqualityFilter() {
        for (int i = 0; i < 5; i++) {
            collection().insertOne(json("a: 1"));
        }
        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().limit(1))).isEqualTo(1);
        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().limit(-1))).isEqualTo(5);
        assertThat(collection().countDocuments(json("a: 1"))).isEqualTo(5);
    }

    @Test
    void testSkipAndLimitWithEmptyFilter() {
        assertThat(collection().countDocuments(json(""), new CountOptions().skip(3))).isEqualTo(0);

        for (int i = 0; i < 10; i++) {
            collection().insertOne(json(""));
        }

        assertThat(collection().countDocuments(json(""), new CountOptions().skip(3))).isEqualTo(7);
        assertThat(collection().countDocuments(json(""), new CountOptions().skip(15))).isEqualTo(0);
        assertThat(collection().countDocuments(json(""), new CountOptions().skip(3).limit(5))).isEqualTo(5);
    }

    @Test
    void testSkipAndLimitWithEqualityFilter() {
        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().skip(3))).isEqualTo(0);

        for (int i = 0; i < 10; i++) {
            collection().insertOne(json("a: 1"));
        }

        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().skip(3))).isEqualTo(7);
        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().skip(3).limit(5))).isEqualTo(5);
        assertThat(collection().countDocuments(json("a: 1"), new CountOptions().skip(15).limit(5))).isEqualTo(0);
    }

}
