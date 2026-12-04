package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractBackendTest.assertMongoWriteException;
import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.date;
import static de.bwaldvogel.mongo.backend.TestUtils.instant;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.Date;

import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Updates;

abstract class UpdateModifierTests {

    abstract MongoCollection<Document> collection();

    @Test
    void testSetFields() {
        Document object = json("_id: 1");

        collection().insertOne(object);
        assertThat(collection().find(object).first()).isEqualTo(object);

        collection().updateOne(object, json("$set: {foo: 'bar'}"));

        Document expected = json("");
        expected.putAll(object);
        expected.put("foo", "bar");

        collection().updateOne(object, json("$set: {bar: 'bla'}"));
        expected.put("bar", "bla");
        assertThat(collection().find(object).first()).isEqualTo(expected);

        assertMongoWriteException(() -> collection().updateOne(object, json("$set: {'foo.bar': 'bla'}")),
            28, "Cannot create field 'bar' in element {foo: \"bar\"}");
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other.foo': '123'}"));
        expected.putAll(json("other: {foo: '123'}"));
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other.foo': 42}"));
        expected.putAll(json("other: {foo: 42}"));
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other.bar': 'x'}"));
        expected.putAll(json("other: {foo: 42, bar: 'x'}"));
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other.bar': null}"));
        expected.putAll(json("other: {foo: 42, bar: null}"));
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other.missing': null}"));
        expected.putAll(json("other: {foo: 42, bar: null, missing: null}"));
        assertThat(collection().find(object).first()).isEqualTo(expected);

        collection().updateOne(object, json("$set: {'other': null}"));
        expected.putAll(json("other: null"));
        assertThat(collection().find(object).first()).isEqualTo(expected);
    }

    @Test
    void testRejectSetFieldAcrossArrayOfDocuments() {
        collection().insertOne(json("_id: 1, foo: [{bar: 1}, {bar: 2}]"));

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$set: {'foo.bar': 3}")),
            28, "Cannot create field 'bar' in element {foo: [ { bar: 1 }, { bar: 2 } ]}");
    }

    @Test
    void testSetArrayIndices() {

        // SERVER-181

        collection().insertOne(json("_id: 1, a: [{x: 0}]"));
        collection().updateOne(json(""), json("$set: {'a.0.x': 3}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [{x: 3}]"));

        collection().updateOne(json(""), json("$set: {'a.1.z': 17}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [{x: 3}, {z: 17}]"));

        collection().updateOne(json(""), json("$set: {'a.0.y': 7}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [{x: 3, y: 7}, {z: 17}]"));

        collection().updateOne(json(""), json("$set: {'a.1': 'test'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [{x: 3, y: 7}, 'test']"));
    }

    @Test
    void testUnsetArrayIndices() {

        // SERVER-273

        collection().insertOne(json("_id: 1, a: [{x: 0}]"));
        collection().updateOne(json(""), json("$unset: {'a.0.x': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [{}]"));

        collection().updateOne(json(""), json("$unset: {'a.0': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [null]"));

        collection().updateOne(json(""), json("$unset: {'a.10': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: [null]"));
    }

    @Test
    void testMax() {
        Document object = json("_id: 1");

        collection().insertOne(object);

        collection().updateOne(object, json("$max: {'foo.bar': 1}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 1}"));

        collection().updateOne(object, json("$max: {'foo.bar': 1}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 1}"));

        collection().updateOne(object, json("$max: {'foo.bar': 10}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 10}"));

        collection().updateOne(object, json("$max: {'foo.bar': -100}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 10}"));

        collection().updateOne(object, json("$max: {'foo.bar': '1'}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : '1'}"));

        collection().updateOne(object, json("$max: {'foo.bar': null}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : '1'}"));

        collection().updateOne(object, json("$max: {'foo.bar': '2', 'buz' : 1}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : '2'}, buz : 1"));
    }

    @Test
    void testMin() {
        Document object = json("_id: 1");

        collection().insertOne(object);

        collection().updateOne(object, json("$min: {'foo.bar': 'b'}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 'b'}"));

        collection().updateOne(object, json("$min: {'foo.bar': 'a'}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 'a'}"));

        collection().updateOne(object, json("$min: {'foo.bar': 10}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 10}"));

        collection().updateOne(object, json("$min: {'foo.bar': 10}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 10}"));

        collection().updateOne(object, json("$min: {'foo.bar': 1}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 1}"));

        collection().updateOne(object, json("$min: {'foo.bar': 100}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : 1}"));

        collection().updateOne(object, json("$min: {'foo.bar': null}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : null}"));

        collection().updateOne(object, json("$min: {'foo.bar': 'a'}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo : {bar : null}"));
    }

    @Test
    void testMinMaxWithLists() {
        collection().insertOne(json("_id: 1, a: [1, 2], b: [3, 4]"));
        collection().insertOne(json("_id: 2"));
        collection().insertOne(json("_id: 3, a: null, b: null"));
        collection().insertOne(json("_id: 4, a: 'abc', b: 'xyz'"));
        collection().insertOne(json("_id: 5, a: 1, b: 2"));

        collection().updateMany(json(""), json("$min: {a: [2, 3], b: [1, 2]}"));

        assertThat(collection().find(json("")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: [1, 2], b: [1, 2]"),
                json("_id: 2, a: [2, 3], b: [1, 2]"),
                json("_id: 3, a: null, b: null"),
                json("_id: 4, a: 'abc', b: 'xyz'"),
                json("_id: 5, a: 1, b: 2")
            );

        collection().updateMany(json(""), json("$max: {a: [1, 3], b: [2, 3]}"));

        assertThat(collection().find(json("")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: [1, 3], b: [2, 3]"),
                json("_id: 2, a: [2, 3], b: [2, 3]"),
                json("_id: 3, a: [1, 3], b: [2, 3]"),
                json("_id: 4, a: [1, 3], b: [2, 3]"),
                json("_id: 5, a: [1, 3], b: [2, 3]")
            );
    }

    // see http://docs.mongodb.org/manual/reference/operator/update/max
    @Test
    void testMaxComparesNumbers() {
        Document object = json("_id: 1, highScore: 800, lowScore: 200");

        collection().insertOne(object);

        collection().updateOne(json("_id: 1"), json("$max: {highScore: 950}"));
        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, highScore: 950, lowScore: 200"));

        collection().updateOne(json("_id: 1"), json("$max: {highScore: 870}"));
        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, highScore: 950, lowScore: 200"));
    }

    // see http://docs.mongodb.org/manual/reference/operator/update/max
    @Test
    void testMaxComparesDates() {
        Document object = new Document("_id", 1).append("desc", "crafts")
            .append("dateEntered", instant("2013-10-01T05:00:00Z"))
            .append("dateExpired", instant("2013-10-01T16:38:16Z"));

        collection().insertOne(object);

        collection().updateOne(json("_id: 1"),
            new Document("$max", new Document("dateExpired", instant("2013-09-30T00:00:00Z"))));
        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, desc: 'crafts'")
                .append("dateEntered", date("2013-10-01T05:00:00Z"))
                .append("dateExpired", date("2013-10-01T16:38:16Z")));

        collection().updateOne(json("_id: 1"),
            new Document("$max", new Document("dateExpired", instant("2014-01-07T00:00:00Z"))));
        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(
            json("_id: 1, desc: 'crafts'")
                .append("dateEntered", date("2013-10-01T05:00:00Z"))
                .append("dateExpired", date("2014-01-07T00:00:00Z")));
    }

    // see http://docs.mongodb.org/manual/reference/operator/update/min
    @Test
    void testMinComparesNumbers() {
        Document object = json("_id: 1, highScore: 800, lowScore: 200");

        collection().insertOne(object);

        collection().updateOne(json("_id: 1"), json("$min: {lowScore: 150}"));
        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, highScore: 800, lowScore: 150"));

        collection().updateOne(json("_id: 1"), json("$min: {lowScore: 250}"));
        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, highScore: 800, lowScore: 150"));
    }

    // see http://docs.mongodb.org/manual/reference/operator/update/min
    @Test
    void testMinComparesDates() {
        Document object = new Document("_id", 1).append("desc", "crafts")
            .append("dateEntered", instant("2013-10-01T05:00:00Z"))
            .append("dateExpired", instant("2013-10-01T16:38:16Z"));

        collection().insertOne(object);

        collection().updateOne(json("_id: 1"),
            new Document("$min", new Document("dateEntered", instant("2013-09-25T00:00:00Z"))));
        assertThat(collection().find(json("_id: 1")).first()) //
            .isEqualTo(json("_id: 1, desc: 'crafts'") //
                .append("dateEntered", date("2013-09-25T00:00:00Z")) //
                .append("dateExpired", date("2013-10-01T16:38:16Z")));

        collection().updateOne(json("_id: 1"),
            new Document("$min", new Document("dateEntered", instant("2014-01-07T00:00:00Z"))));
        assertThat(collection().find(json("_id: 1")).first()) //
            .isEqualTo(json("_id: 1, desc: 'crafts'") //
                .append("dateEntered", date("2013-09-25T00:00:00Z")) //
                .append("dateExpired", date("2013-10-01T16:38:16Z")));
    }

    @Test
    void testUnsetFields() {
        Document obj = json("_id: 1, a: 1, b: null, c: 'value'");
        collection().insertOne(obj);
        assertMongoWriteException(() -> collection().updateOne(obj, json("$unset: {_id: ''}")),
            66, "Performing an update on the path '_id' would modify the immutable field '_id'");

        collection().updateOne(json("_id: 1"), json("$unset: {'a.b.z': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: 1, b: null, c: 'value'"));

        collection().updateOne(obj, json("$unset: {a: '', b: ''}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, c: 'value'"));

        collection().updateOne(obj, Updates.unset("c.y"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, c: 'value'"));

        collection().replaceOne(json("_id: 1"), json("a: {b: 'foo', c: 'bar'}"));

        collection().updateOne(json("_id: 1"), json("$unset: {'a.b': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: {c: 'bar'}"));

        collection().updateOne(json("_id: 1"), json("$unset: {'a.b.z': 1}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, a: {c: 'bar'}"));
    }

    @Test
    void testMultiply() {
        Document object = json("_id: 1");

        collection().insertOne(object);

        collection().updateOne(object, json("$mul: {a: 2}, $set: {b: 2}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, a: 0, b: 2"));

        collection().updateOne(object, json("$mul: {b: 2.5}, $inc: {a: 0.5}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, a: 0.5, b: 5.0"));
    }

    @Test
    void testRejectInvalidMultiply() {
        Document object = json("_id: 1, foo: 'x', bar: 1");

        collection().insertOne(object);

        assertMongoWriteException(() -> collection().updateOne(object, json("$mul: {_id: 2}")),
            66, "Performing an update on the path '_id' would modify the immutable field '_id'");

        assertMongoWriteException(() -> collection().updateOne(object, json("$mul: {foo: 2}")),
            14, "Cannot apply $mul to a value of non-numeric type. {_id: 1} has the field 'foo' of non-numeric type string");

        assertMongoWriteException(() -> collection().updateOne(object, json("$mul: {bar: 'x'}")),
            14, "Cannot multiply with non-numeric argument: {bar: \"x\"}");
    }

    @Test
    void testRejectInvalidCurrentDateType() {
        Document object = json("_id: 1");

        collection().insertOne(object);

        assertMongoWriteException(() -> collection().updateOne(object, json("$currentDate: {lastModified: null}")),
            2, "null is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).");

        assertMongoWriteException(() -> collection().updateOne(object, json("$currentDate: {lastModified: 123.456}")),
            2, "double is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).");

        assertMongoWriteException(() -> collection().updateOne(object, json("$currentDate: {lastModified: 'foo'}")),
            2, "string is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).");

        assertMongoWriteException(() -> collection().updateOne(object, json("$currentDate: {lastModified: {$type: 'foo'}}")),
            2, "The '$type' string field is required to be 'date' or 'timestamp': {$currentDate: {field : {$type: 'date'}}}");

        assertThat(collection().find(object).first()).isEqualTo(object);
    }

    @Test
    void testCurrentDate() {
        Document object = json("_id: 1");
        collection().insertOne(object);

        collection().updateOne(object, json("$currentDate: {'x.lastModified': true}"));
        assertThat(((Document) collection().find(object).first().get("x")).get("lastModified"))
            .isInstanceOf(Date.class);

        collection().updateOne(object, json("$currentDate: {'x.lastModified': {$type: 'date'}}"));
        assertThat(((Document) collection().find(object).first().get("x")).get("lastModified"))
            .isInstanceOf(Date.class);

        collection().updateOne(object, json("$currentDate: {'x.lastModified': {$type: 'timestamp'}}"));
        assertThat(((Document) collection().find(object).first().get("x")).get("lastModified"))
            .isInstanceOf(BsonTimestamp.class);
    }

    @Test
    void testRenameFields() {
        Document object = json("_id: 1, foo: 'x', bar: 'y'");
        collection().insertOne(object);

        collection().updateOne(json("_id: 1"), json("$rename: {foo: 'foo2', bar: 'bar2'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, foo2: 'x', bar2: 'y'"));

        collection().updateOne(json("_id: 1"), json("$rename: {'bar2': 'foo', foo2: 'bar'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, bar: 'x', foo: 'y'"));

        collection().updateOne(json("_id: 1"), json("$rename: {'bar': 'bar2', 'missing': 'foo'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, bar2: 'x', foo: 'y'"));
    }

    @Test
    void testRenameNestedFields() {
        Document object = json("_id: 1, foo: { a: 1, b: 2 }, bar: { c: 3, d: 4 }}");
        collection().insertOne(object);

        collection().updateOne(json("_id: 1"), json("$rename: {'foo.a': 'foo.z', 'bar.c': 'bar.x'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, foo: { z: 1, b: 2 }, bar: { x: 3, d: 4 }}"));

        collection().updateOne(json("_id: 1"), json("$rename: {'foo.z': 'foo.a', 'bar.a': 'bar.b'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, foo: { a: 1, b: 2 }, bar: { x: 3, d: 4 }}"));

        collection().updateOne(json("_id: 1"), json("$rename: {'missing.a': 'missing.b'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, foo: { a: 1, b: 2 }, bar: { x: 3, d: 4 }}"));

        collection().updateOne(json("_id: 1"), json("$rename: {'foo.a': 'a', 'bar.x': 'bar.c'}"));
        assertThat(collection().find().first()).isEqualTo(json("_id: 1, foo: { b: 2 }, bar: { c: 3, d: 4 }, a: 1}"));

        assertThatExceptionOfType(MongoWriteException.class)
            .isThrownBy(() -> collection().updateOne(json("_id: 1"), json("$rename: {'foo.b.c': 'foo.b.d'}")));
    }

    @Test
    void testRejectInvalidRename() {
        Document object = json("_id: 1, foo: 'x', bar: 'y'");
        collection().insertOne(object);

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$rename: {foo: 12345}")),
            2, "The 'to' field for $rename must be a string: foo: 12345");

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$rename: {'_id': 'id'}")),
            66, "Performing an update on the path '_id' would modify the immutable field '_id'");

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$rename: {foo: '_id'}")),
            66, "Performing an update on the path '_id' would modify the immutable field '_id'");

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$rename: {foo: 'bar', 'bar': 'bar2'}")),
            40, "Updating the path 'bar' would create a conflict at 'bar'");

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$rename: {bar: 'foo', bar2: 'foo'}")),
            40, "Updating the path 'foo' would create a conflict at 'foo'");
    }

}
