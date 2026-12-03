package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;

import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.IndexOptions;

abstract class CappedCollectionTests {

    abstract MongoDatabase database();

    @Test
    void testCreateWithoutSize() {
        String newCollectionName = "some-collection";
        assertThat(database().listCollectionNames()).doesNotContain(newCollectionName);

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> database().createCollection("some-collection", new CreateCollectionOptions().capped(true)))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 72 (InvalidOptions): 'the 'size' field is required when 'capped' is true'");
    }

    private MongoCollection<Document> createCappedCollection(long size, long maxDocuments) {
        database().createCollection("capped", new CreateCollectionOptions().capped(true).sizeInBytes(size).maxDocuments(maxDocuments));
        return database().getCollection("capped");
    }

    @Test
    void testMaxDocumentsAndNaturalOrder() {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        for (int id : new int[] {30, 10, 20, 50, 40, 60, 70}) {
            capped.insertOne(new Document("_id", id));
        }
        assertThat(capped.find()).containsExactly(json("_id: 40"), json("_id: 60"), json("_id: 70"));
        assertThat(capped.find().sort(json("$natural: -1")))
            .containsExactly(json("_id: 70"), json("_id: 60"), json("_id: 40"));
        assertThat(capped.countDocuments()).isEqualTo(3);
    }

    private long openCappedCursor() {
        return openCappedCursor(true);
    }

    private long openCappedCursor(boolean explicitNaturalOrder) {
        Document query = json("find: 'capped', batchSize: 1");
        if (explicitNaturalOrder) {
            query.append("sort", json("$natural: 1"));
        }
        Document cursor = database().runCommand(query).get("cursor", Document.class);
        assertThat(cursor.getList("firstBatch", Document.class)).containsExactly(json("_id: 1"));
        long cursorId = cursor.getLong("id");
        assertThat(cursorId).isNotZero();
        return cursorId;
    }

    private Document getMoreCapped(long cursorId) {
        return database().runCommand(new Document("getMore", cursorId).append("collection", "capped").append("batchSize", 10))
            .get("cursor", Document.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCursorSkipsDeletedUnreadDocument(boolean explicitNaturalOrder) {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        long cursorId = openCappedCursor(explicitNaturalOrder);
        capped.deleteOne(json("_id: 2"));
        Document cursor = getMoreCapped(cursorId);
        assertThat(cursor.getList("nextBatch", Document.class)).containsExactly(json("_id: 3"));
        assertThat(cursor.getLong("id")).isZero();
    }

    @Test
    void testCursorSeesNewInsertsBeforeExhaustion() {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        long cursorId = openCappedCursor();
        capped.insertOne(json("_id: 4"));
        assertThat(getMoreCapped(cursorId).getList("nextBatch", Document.class))
            .containsExactly(json("_id: 2"), json("_id: 3"), json("_id: 4"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"delete", "evict", "reuse"})
    void testCursorLosesDeletedPosition(String action) {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        long cursorId = openCappedCursor();
        if (action.equals("evict")) {
            capped.insertOne(json("_id: 4"));
        } else {
            capped.deleteOne(json("_id: 1"));
            if (action.equals("reuse")) {
                capped.insertOne(json("_id: 1"));
            }
        }
        assertThatExceptionOfType(MongoCommandException.class).isThrownBy(() -> getMoreCapped(cursorId))
            .extracting(MongoCommandException::getErrorCode).isEqualTo(136);
        assertThatExceptionOfType(MongoCommandException.class).isThrownBy(() -> getMoreCapped(cursorId))
            .extracting(MongoCommandException::getErrorCode).isEqualTo(43);
    }

    @Test
    void testCursorSeesReinsertedUnreadDocumentAtEnd() {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        long cursorId = openCappedCursor();
        capped.deleteOne(json("_id: 2"));
        capped.insertOne(json("_id: 2"));
        assertThat(getMoreCapped(cursorId).getList("nextBatch", Document.class))
            .containsExactly(json("_id: 3"), json("_id: 2"));
    }

    @Test
    void testCursorClosesAtEnd() {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        long cursorId = openCappedCursor();
        Document cursor = getMoreCapped(cursorId);
        assertThat(cursor.getList("nextBatch", Document.class)).containsExactly(json("_id: 2"), json("_id: 3"));
        assertThat(cursor.getLong("id")).isZero();
        capped.insertOne(json("_id: 4"));
        assertThatExceptionOfType(MongoCommandException.class).isThrownBy(() -> getMoreCapped(cursorId))
            .extracting(MongoCommandException::getErrorCode).isEqualTo(43);
    }

    @Test
    void testCursorFilterProjectionSkipAndLimit() {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        for (int id = 1; id <= 6; id++) {
            capped.insertOne(new Document("_id", id).append("value", id));
        }
        Document cursor = database().runCommand(json("find: 'capped', batchSize: 1, sort: {$natural: 1}, "
            + "filter: {value: {$gte: 2}}, projection: {_id: 0, value: 1}, skip: 1, limit: 3"))
            .get("cursor", Document.class);
        assertThat(cursor.getList("firstBatch", Document.class)).containsExactly(json("value: 3"));
        capped.deleteOne(json("_id: 4"));
        capped.updateOne(json("_id: 3"), json("$set: {value: 0}"));
        cursor = getMoreCapped(cursor.getLong("id"));
        assertThat(cursor.getList("nextBatch", Document.class)).containsExactly(json("value: 5"), json("value: 6"));
        assertThat(cursor.getLong("id")).isZero();
    }

    @Test
    void testCursorReverseNaturalOrder() {
        MongoCollection<Document> capped = createCappedCollection(4096, 10);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        Document cursor = database().runCommand(json("find: 'capped', batchSize: 1, sort: {$natural: -1}"))
            .get("cursor", Document.class);
        assertThat(cursor.getList("firstBatch", Document.class)).containsExactly(json("_id: 3"));
        capped.deleteOne(json("_id: 2"));
        capped.insertOne(json("_id: 4"));
        assertThat(getMoreCapped(cursor.getLong("id")).getList("nextBatch", Document.class))
            .containsExactly(json("_id: 1"));
    }

    @Test
    void testNaturalOrderWithIndexedFilter() {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        capped.insertMany(List.of(json("_id: 30"), json("_id: 10"), json("_id: 20")));
        Document filter = json("_id: {$in: [10, 20, 30]}");
        assertThat(capped.find(filter).sort(json("$natural: 1")))
            .containsExactly(json("_id: 30"), json("_id: 10"), json("_id: 20"));
        assertThat(capped.find(filter).sort(json("$natural: -1")))
            .containsExactly(json("_id: 20"), json("_id: 10"), json("_id: 30"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDeleteMiddleDocument(boolean findAndDelete) {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        capped.insertMany(List.of(json("_id: 30"), json("_id: 10"), json("_id: 20")));
        if (findAndDelete) {
            assertThat(capped.findOneAndDelete(json("_id: 10"))).isEqualTo(json("_id: 10"));
        } else {
            assertThat(capped.deleteOne(json("_id: 10")).getDeletedCount()).isEqualTo(1);
        }
        assertThat(capped.find()).containsExactly(json("_id: 30"), json("_id: 20"));
        assertThat(capped.find(json("_id: 10"))).isEmpty();
        capped.insertOne(json("_id: 40"));
        assertThat(capped.find()).containsExactly(json("_id: 30"), json("_id: 20"), json("_id: 40"));
        capped.insertOne(json("_id: 50"));
        assertThat(capped.find()).containsExactly(json("_id: 20"), json("_id: 40"), json("_id: 50"));
        assertThat(capped.find().sort(json("$natural: -1")))
            .containsExactly(json("_id: 50"), json("_id: 40"), json("_id: 20"));
    }

    @Test
    void testDeleteManyAndReuseId() {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        capped.insertMany(List.of(json("_id: 30"), json("_id: 10"), json("_id: 20")));
        assertThat(capped.deleteMany(json("_id: {$in: [30, 10]}")).getDeletedCount()).isEqualTo(2);
        capped.insertOne(json("_id: 10"));
        capped.insertOne(json("_id: 30"));
        capped.insertOne(json("_id: 40"));
        assertThat(capped.find()).containsExactly(json("_id: 10"), json("_id: 30"), json("_id: 40"));
        assertThat(capped.deleteMany(json("{}")).getDeletedCount()).isEqualTo(3);
        capped.insertOne(json("_id: 20"));
        assertThat(capped.find()).containsExactly(json("_id: 20"));
    }

    @Test
    void testMaxSize() {
        MongoCollection<Document> capped = createCappedCollection(512, 0);
        for (int i = 1; i <= 15; i++) {
            capped.insertOne(new Document("_id", i).append("data", "data".repeat(20)));
        }
        assertThat(capped.find().projection(json("_id: 1")))
            .containsExactly(json("_id: 12"), json("_id: 13"), json("_id: 14"), json("_id: 15"));
    }

    @Test
    void testLargeInsertEvictsMultipleDocuments() {
        MongoCollection<Document> capped = createCappedCollection(512, 0);
        for (int i = 1; i <= 4; i++) {
            capped.insertOne(new Document("_id", i).append("data", "x".repeat(80)));
        }
        capped.insertOne(new Document("_id", 5).append("data", "x".repeat(350)));
        assertThat(capped.find().projection(json("_id: 1"))).containsExactly(json("_id: 4"), json("_id: 5"));
    }

    @Test
    void testSizeLimitBeforeDocumentLimit() {
        MongoCollection<Document> capped = createCappedCollection(512, 10);
        for (int i = 1; i <= 10; i++) {
            capped.insertOne(new Document("_id", i).append("data", "x".repeat(200)));
        }
        assertThat(capped.find().projection(json("_id: 1"))).containsExactly(json("_id: 9"), json("_id: 10"));
    }

    @Test
    void testFailedInsertPreservesDocuments() {
        MongoCollection<Document> capped = createCappedCollection(512, 2);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2")));
        assertThatExceptionOfType(MongoWriteException.class).isThrownBy(() -> capped.insertOne(json("_id: 1")));
        assertThat(capped.find()).containsExactly(json("_id: 1"), json("_id: 2"));
    }

    @Test
    void testDocumentLargerThanLimit() {
        MongoCollection<Document> capped = createCappedCollection(512, 0);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2")));
        Document largeDocument = new Document("_id", 3).append("data", "x".repeat(1024));
        capped.insertOne(largeDocument);
        assertThat(capped.find()).containsExactly(largeDocument);
        capped.insertOne(json("_id: 4"));
        assertThat(capped.find()).containsExactly(json("_id: 4"));
    }

    @Test
    void testGrowingUpdate() {
        MongoCollection<Document> capped = createCappedCollection(512, 0);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2")));
        capped.updateOne(json("_id: 1"), new Document("$set", new Document("data", "x".repeat(1024))));
        assertThat(capped.countDocuments()).isEqualTo(2);
        capped.insertOne(json("_id: 3"));
        assertThat(capped.find()).containsExactly(json("_id: 2"), json("_id: 3"));
    }

    @Test
    void testUpdatePreservesOrder() {
        MongoCollection<Document> capped = createCappedCollection(4096, 3);
        capped.insertMany(List.of(json("_id: 30, value: 'a'"), json("_id: 10, value: 'b'"), json("_id: 20, value: 'c'")));
        capped.updateOne(json("_id: 30"), json("$set: {value: 'z'}"));
        capped.insertOne(json("_id: 40, value: 'd'"));
        assertThat(capped.find()).containsExactly(json("_id: 10, value: 'b'"), json("_id: 20, value: 'c'"), json("_id: 40, value: 'd'"));
    }

    @Test
    void testDropAndRecreate() {
        MongoCollection<Document> capped = createCappedCollection(512, 2);
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2"), json("_id: 3")));
        capped.drop();
        capped = createCappedCollection(512, 2);
        capped.insertMany(List.of(json("_id: 30"), json("_id: 10"), json("_id: 20")));
        assertThat(capped.find()).containsExactly(json("_id: 10"), json("_id: 20"));
    }

    @Test
    void testExactSizeLimit() {
        MongoCollection<Document> capped = createCappedCollection(27, 0);
        // A BSON document containing only an int32 _id occupies 14 bytes.
        capped.insertMany(List.of(json("_id: 1"), json("_id: 2")));
        assertThat(capped.find()).containsExactly(json("_id: 2"));
    }

    @Test
    void testStatistics() {
        createCappedCollection(513, 3);
        Document stats = database().runCommand(json("collStats: 'capped'"));
        assertThat(stats.get("capped")).isEqualTo(true);
        assertThat(((Number) stats.get("maxSize")).longValue()).isEqualTo(513);
        assertThat(((Number) stats.get("max")).longValue()).isEqualTo(3);
    }

    @Test
    void testEvictionRemovesIndexEntries() {
        MongoCollection<Document> capped = createCappedCollection(4096, 2);
        capped.createIndex(json("value: 1"), new IndexOptions().unique(true));
        capped.insertMany(List.of(json("_id: 1, value: 'a'"), json("_id: 2, value: 'b'"), json("_id: 3, value: 'c'")));
        assertThat(capped.find(json("value: 'a'"))).isEmpty();
        capped.insertOne(json("_id: 1, value: 'a'"));
        assertThat(capped.find()).containsExactly(json("_id: 3, value: 'c'"), json("_id: 1, value: 'a'"));
        assertThat(capped.find(json("value: 'b'"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0})
    void testInvalidSize(long size) {
        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> database().runCommand(new Document("create", "capped").append("capped", true).append("size", size)))
            .extracting(MongoCommandException::getErrorCode).isEqualTo(51024);
        assertThat(database().listCollectionNames()).doesNotContain("capped");
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0})
    void testUnlimitedDocumentCount(long max) {
        MongoCollection<Document> capped = createCappedCollection(4096, max);
        for (int i = 1; i <= 5; i++) {
            capped.insertOne(new Document("_id", i));
        }
        assertThat(capped.countDocuments()).isEqualTo(5);
    }

    @Test
    void testOptions() {
        createCappedCollection(513, 3);
        Document options = database().listCollections().filter(json("name: 'capped'")).first().get("options", Document.class);
        assertThat(((Number) options.get("size")).longValue()).isEqualTo(513);
        assertThat(options.get("capped")).isEqualTo(true);
        assertThat(((Number) options.get("max")).longValue()).isEqualTo(3);
    }

}
