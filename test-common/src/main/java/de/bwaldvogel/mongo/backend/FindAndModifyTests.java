package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.stream.Stream;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;

abstract class FindAndModifyTests {

    abstract MongoCollection<Document> collection();

    abstract MongoDatabase database();

    private String getCollectionName() {
        return collection().getNamespace().getCollectionName();
    }

    @Test
    void testCommandRequiresUpdateOrRemove() {
        Document cmd = new Document("findandmodify", getCollectionName());

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> database().runCommand(cmd))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): 'Either an update or remove=true must be specified'");
    }

    @Test
    void testCommandRejectsIdUpdate() {
        collection().insertOne(json("_id: 1"));

        Document cmd = new Document("findAndModify", getCollectionName());
        cmd.put("query", json("_id: 1"));
        cmd.put("update", new Document("$inc", json("_id: 1")));

        assertThat(collection().find().first()).isEqualTo(json("_id: 1"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> database().runCommand(cmd))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 66 (ImmutableField): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Performing an update on the path '_id' would modify the immutable field '_id'");
    }

    @Test
    void testCommandUpdatesDocument() {
        collection().insertOne(json("_id: 1"));

        Document cmd = new Document("findAndModify", getCollectionName());
        cmd.put("query", json("_id: 1"));
        cmd.put("update", json("$inc: {a: 1}"));

        Document result = database().runCommand(cmd);
        assertThat(result.get("lastErrorObject")).isEqualTo(json("updatedExisting: true, n: 1"));
        assertThat(result.getDouble("ok")).isEqualTo(1.0);

        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: 1"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/75
    @Test
    void testRejectUpdatesToSameField() {
        collection().insertOne(json("_id: 1"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$inc: {x: 0, a: 1}, $set: {a: 2}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 40 (ConflictingUpdateOperators): 'Updating the path 'a' would create a conflict at 'a'");
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/75
    @Test
    void testRejectUpdatesToFieldAndSubfield() {
        collection().insertOne(json("_id: 1, a: {b: {c: 1}}"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$set: {'x': 1, 'a.b': {c: 1}}, $inc: {'a.b.c': 1}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 40 (ConflictingUpdateOperators): 'Updating the path 'a.b.c' would create a conflict at 'a.b'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$set: {'x': 1, 'a.b.c': 1}, $unset: {'a.b': 1}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 40 (ConflictingUpdateOperators): 'Updating the path 'a.b' would create a conflict at 'a.b'");
    }

    @Test
    void testUpdateRejectsIdChange() {
        collection().insertOne(json("_id: 1, a: 1"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$inc: {_id: 1}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 66 (ImmutableField): " +
                "'Plan executor error during findAndModify :: caused by ::" +
                " Performing an update on the path '_id' would modify the immutable field '_id'");
    }

    @Test
    void testReturnsUpdatedDocument() {
        collection().insertOne(json("_id: 1, a: 1"));
        Document result = collection().findOneAndUpdate(json("_id: 1"), json("$inc: {a: 1}"),
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: 2"));
    }

    @Test
    void testUpdateReturnsNullWhenNoDocumentMatches() {
        collection().insertOne(json("_id: 1, a: 1"));
        Document result = collection().findOneAndUpdate(json("_id: 2"), new Document("$inc", json("a: 1")));

        assertThat(result).isNull();
        assertThat(collection().countDocuments()).isEqualTo(1);
    }

    @Test
    void testDeleteReturnsRemovedDocument() {
        collection().insertOne(json("_id: 1, a: 1"));
        Document result = collection().findOneAndDelete(json("_id: 1"));

        assertThat(result).isEqualTo(json("_id: 1, a: 1"));
        assertThat(collection().countDocuments()).isZero();
    }

    // https://github.com/foursquare/fongo/issues/32
    @Test
    void testReturnsUpdatedNestedFields() {
        collection().insertOne(json("_id: 1, a: 1, b: {c: 1}"));

        Document query = json("_id: 1");
        Document update = json("$inc: {a: 1, 'b.c': 1}");
        Document result = collection().findOneAndUpdate(query, update,
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: 2, b: {c: 2}"));
    }

    @Test
    void testReturnsDocumentAfterMax() {
        collection().insertOne(json("_id: 1, a: 1, b: {c: 1}"));

        Document query = json("_id: 1");
        Document update = json("$max: {a: 2, 'b.c': 2, d : 'd'}");
        Document result = collection().findOneAndUpdate(query, update,
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: 2, b: {c: 2}, d : 'd'"));
    }

    @Test
    void testReturnsDocumentAfterMin() {
        collection().insertOne(json("_id: 1, a: 2, b: {c: 1}"));

        Document query = json("_id: 1");
        Document update = json("$min: {a: 1, 'b.c': 2, d : 'd'}");
        Document result = collection().findOneAndUpdate(query, update,
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: 1, b: {c: 1}, d : 'd'"));
    }

    // https://github.com/foursquare/fongo/issues/32
    @Test
    void testReturnsDocumentBeforeUpdate() {
        collection().insertOne(json("_id: 1, a: 1, b: {c: 1}"));

        Document query = json("_id: 1");
        Document update = json("$inc: {a: 1, 'b.c': 1}");
        Document result = collection().findOneAndUpdate(query, update,
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isEqualTo(json("_id: 1, a: 1, b: {c: 1}"));
        assertThat(collection().find(query).first()).isEqualTo(json("_id: 1, a: 2, b: {c: 2}"));
    }

    @Test
    void testUpdateSelectsDocumentBySortOrder() {
        collection().insertOne(json("_id: 1, a: 15"));
        collection().insertOne(json("_id: 2, a: 10"));
        collection().insertOne(json("_id: 3, a: 20"));

        Document order = json("a: 1");
        Document result = collection().findOneAndUpdate(json(""), json("$inc: {a: 1}"),
            new FindOneAndUpdateOptions().sort(order).returnDocument(ReturnDocument.AFTER));
        assertThat(result).isEqualTo(json("_id: 2, a: 11"));

        order = json("a: -1");
        result = collection().findOneAndUpdate(json(""), json("$inc: {a: 1}"),
            new FindOneAndUpdateOptions().sort(order).returnDocument(ReturnDocument.AFTER));
        assertThat(result).isEqualTo(json("_id: 3, a: 21"));
    }

    @Test
    void testUpsertReturnsInsertedDocument() {
        Document result = collection().findOneAndUpdate(json("_id: 1"), json("$inc: {a: 1}"),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: 1"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: 1"));
    }

    @Test
    void testUpsertReturnsNullWithReturnBefore() {
        Document result = collection().findOneAndUpdate(json("_id: 1"), json("$inc: {a: 1}"),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isNull();
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: 1"));
    }

    private static Stream<Arguments> upsertIdFilterArguments() {
        return Stream.of(
            Arguments.of("_id: 'some value'", false, "_id: 'some value', value: 100"),
            Arguments.of("'$and': [{_id: 'some value'}]", false, "_id: 'some value', value: 100"),
            Arguments.of("'$and': [{_id: 'some value'}, {other: 123}]", false, "_id: 'some value', other: 123, value: 100"),
            Arguments.of("'$or': [{_id: 'some value'}]", false, "_id: 'some value', value: 100"),
            Arguments.of("'$or': [{_id: 'some value'}, {other: 123}]", true, "value: 100"),
            Arguments.of("'$or': [{_id: 'some value', other: 123}]", false, "_id: 'some value', other: 123, value: 100"),
            Arguments.of("'$or': [{_id: 'some value'}, {$and: [{other: 123}, {more: 'abc'}]}]", true, "value: 100"),
            Arguments.of("'$and': [{other: 123}, {$and: [{_id: 'some value'}, {more: 'abc'}]}]", false, "_id: 'some value', other: 123, more: 'abc', value: 100")
        );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/208
    @ParameterizedTest
    @MethodSource("upsertIdFilterArguments")
    void testUpsertIdFromFilter(String query, boolean randomObjectIdExpected, String expectedDocument) {
        collection().findOneAndUpdate(
            json(query),
            json("{'$set': {value: 100}}"),
            new FindOneAndUpdateOptions().upsert(true));

        if (randomObjectIdExpected) {
            Document document = collection().find().first();
            assertThat(document.remove("_id")).isInstanceOf(ObjectId.class);
            assertThat(document).isEqualTo(json(expectedDocument));
        } else {
            assertThat(collection().find())
                .containsExactly(json(expectedDocument));
        }
    }

    @Test
    void testDeleteReturnsDocumentWithArray() {
        collection().insertOne(json("_id: 1, a: [1]"));
        Document result = collection().findOneAndDelete(json("_id: 1"));
        assertThat(result).isEqualTo(json("_id: 1, a: [1]"));
        assertThat(collection().countDocuments()).isZero();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/164
    @Test
    void testUpdateWithReturnBeforeOnMissingArrayDocument() {
        Document result = collection().findOneAndUpdate(json("_id: 1, a: [5, 8]"), json("$set: {'a.$[]': 1}"),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isNull();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/164
    @Test
    void testReplaceWithReturnBeforeOnMissingDocument() {
        Document result = collection().findOneAndReplace(json("_id: 1"), json("_id: 1, a: [5, 8]"),
            new FindOneAndReplaceOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isNull();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/164
    @Test
    void testUpdateReturnsPreviousArray() {
        collection().insertOne(json("_id: 1, a: [5, 8]"));

        Document result = collection().findOneAndUpdate(json("_id: 1, a: [5, 8]"), json("$set: {'a.$[]': 1}"),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isEqualTo(json("_id: 1, a: [5, 8]"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/164
    @Test
    void testReplaceReturnsPreviousDocument() {
        collection().insertOne(json("_id: 1, a: [5, 8]"));

        Document result = collection().findOneAndReplace(json("_id: 1"), json("_id: 1, a: [3, 3]"),
            new FindOneAndReplaceOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));

        assertThat(result).isEqualTo(json("_id: 1, a: [5, 8]"));
    }

}
