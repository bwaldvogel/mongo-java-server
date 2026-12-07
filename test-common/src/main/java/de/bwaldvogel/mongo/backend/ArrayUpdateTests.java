package de.bwaldvogel.mongo.backend;

import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Updates.addEachToSet;
import static com.mongodb.client.model.Updates.pull;
import static com.mongodb.client.model.Updates.pullByFilter;
import static com.mongodb.client.model.Updates.set;
import static de.bwaldvogel.mongo.backend.AbstractBackendTest.assertMongoWriteException;
import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;
import java.util.regex.Pattern;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;

abstract class ArrayUpdateTests {

    abstract MongoCollection<Document> collection();

    abstract void assumePushSliceTestsEnabled();

    @Test
    void testPush() {
        Document idObj = json("_id: 1");
        collection().insertOne(idObj);
        collection().updateOne(idObj, json("$push: {'field.subfield.subsubfield': 'value'}"));
        Document expected = json("_id: 1, field: {subfield: {subsubfield: ['value']}}");
        assertThat(collection().find(idObj).first()).isEqualTo(expected);

        // push to non-array
        collection().updateOne(idObj, json("$set: {field: 'value'}"));
        assertMongoWriteException(() -> collection().updateOne(idObj, json("$push: {field: 'value'}")),
            2, "The field 'field' must be an array but is of type string in document {_id: 1}");

        // push with multiple fields

        Document pushObj = json("$push: {field1: 'value', field2: 'value2'}");
        collection().updateOne(idObj, pushObj);

        expected = json("_id: 1, field: 'value', field1: ['value'], field2: ['value2']");
        assertThat(collection().find(idObj).first()).isEqualTo(expected);

        // push duplicate
        pushObj = json("$push: {field1: 'value'}");
        collection().updateOne(idObj, pushObj);
        expected.put("field1", List.of("value", "value"));
        assertThat(collection().find(idObj).first()).isEqualTo(expected);
    }

    @Test
    void testPushDollarFieldName() {
        collection().insertOne(json("_id: 1"));

        collection().updateOne(json(""), json("$push: {value: {$position: 1}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: [{$position: 1}]"));
    }

    @Test
    void testPushEach() {
        collection().insertOne(json("_id: 1"));
        collection().insertOne(json("_id: 2, value: [0]"));

        collection().updateMany(json(""), json("$push: {value: {$each: [1, 2, 3, {key: 'value'}]}}"));

        assertThat(collection().find())
            .containsExactlyInAnyOrder(
                json("_id: 1, value: [1, 2, 3, {key: 'value'}]"),
                json("_id: 2, value: [0, 1, 2, 3, {key: 'value'}]")
            );
    }

    @Test
    void testPushWithPositiveSlice() {
        assumePushSliceTestsEnabled();

        collection().insertOne(json("_id: 1"));

        collection().updateOne(json(""), json("$push: {value: {$each: ['a', 'b', 'c'], $slice: 4}}"));
        collection().updateOne(json(""), json("$push: {value: {$each: [1, 2, 3], $slice: 4}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: ['a', 'b', 'c', 1]"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/166
    @Test
    void testPushWithNegativeAndZeroSlice() {
        collection().insertOne(json("_id: 1"));

        collection().updateOne(json(""), json("$push: {value: {$each: ['a', 'b', 'c'], $slice: -2}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: ['b', 'c']"));

        collection().updateOne(json(""), json("$push: {value: {$each: [1, 2], $slice: -5}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: ['b', 'c', 1, 2]"));

        collection().updateOne(json(""), json("$push: {value: {$each: ['x', 'y', 'z'], $slice: 0}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: []"));
    }

    @Test
    void testPushSort() {
        collection().insertOne(json("_id: 1"));

        collection().updateOne(json(""), json("$push: {value: {$each: [1, 5, 6, 3], $sort: -1}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [6, 5, 3, 1]"));

        collection().updateOne(json(""), json("$push: {value: {$each: [{value: 1}, {value: 3}, {value: 2}], $sort: {value: 1}}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [6, 5, 3, 1, {value: 1}, {value: 2}, {value: 3}]"));
    }

    @Test
    void testPushSortAndSlice() {
        assumePushSliceTestsEnabled();

        collection().insertOne(json("_id: 1, quizzes: [{wk: 2, score: 9}, {wk: 1, score: 10}]"));

        collection().updateOne(json(""), json("$push: {quizzes: {" +
            "$each: [{wk: 5, score: 8}, {wk: 6, score: 7}, {wk: 7, score: 6}]," +
            "$sort: { score: -1 }," +
            "$slice: 3}}"));

        assertThat(collection().find())
            .containsExactly(
                json("_id: 1, quizzes: [" +
                    "{wk: 1, score: 10}," +
                    "{wk: 2, score: 9}," +
                    "{wk: 5, score: 8}" +
                    "]")
            );
    }

    @Test
    void testPushPosition() {
        collection().insertOne(json("_id: 1, value: [1, 2]"));

        collection().updateOne(json(""), json("$push: {value: {$each: [3, 4], $position: 10}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [1, 2, 3, 4]"));

        collection().updateOne(json(""), json("$push: {value: {$each: ['x'], $position: 2}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [1, 2, 'x', 3, 4]"));

        collection().updateOne(json(""), json("$push: {value: {$each: ['y'], $position: -2}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [1, 2, 'x', 'y', 3, 4]"));
    }

    @Test
    void testRejectUnknownPushEachModifier() {
        collection().insertOne(json("_id: 1"));

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$push: {value: {$each: [1, 2, 3], $illegal: 1}}")),
            2, "Unrecognized clause in $push: $illegal");
    }

    @Test
    void testRejectInvalidPushEachOptions() {
        collection().insertOne(json("_id: 1"));

        assertMongoWriteException(() -> collection().updateOne(json(""), json("$push: {value: {$each: [1, 2, 3], $slice: 'abc'}}")),
            2, "The value for $slice must be an integer value but was given type: string");

        assertMongoWriteException(() -> collection().updateOne(json(""), json("$push: {value: {$each: [1, 2, 3], $sort: 'abc'}}")),
            2, "The $sort is invalid: use 1/-1 to sort the whole element, or {field:1/-1} to sort embedded fields");

        assertMongoWriteException(() -> collection().updateOne(json(""), json("$push: {value: {$each: [1, 2, 3], $position: 'abc'}}")),
            2, "The value for $position must be an integer value, not of type: string");
    }

    @Test
    void testRejectUnsupportedPushAll() {
        collection().insertOne(json("_id: 1"));

        assertMongoWriteException(() -> collection().updateOne(json(""), json("$pushAll: {field: 'value'}")),
            9, "Unknown modifier: $pushAll. Expected a valid update modifier or pipeline-style update specified as an array");
    }

    @Test
    void testAddToSet() {
        Document idObj = json("_id: 1");
        collection().insertOne(idObj);
        collection().updateOne(idObj, json("$addToSet: {'field.subfield.subsubfield': 'value'}"));
        assertThat(collection().find(idObj).first()).isEqualTo(json("_id: 1, field: {subfield: {subsubfield: ['value']}}"));

        // addToSet to non-array
        collection().updateOne(idObj, json("$set: {field: 'value'}"));
        assertThatExceptionOfType(MongoWriteException.class)
            .isThrownBy(() -> collection().updateOne(idObj, json("$addToSet: {field: 'value'}")))
            .withMessageContaining("Cannot apply $addToSet to non-array field. Field named 'field' has non-array type string");

        // addToSet with multiple fields

        collection().updateOne(idObj, json("$addToSet: {field1: 'value', field2: 'value2'}"));

        assertThat(collection().find(idObj).first())
            .isEqualTo(json("_id: 1, field: 'value', field1: ['value'], field2: ['value2']"));

        // addToSet duplicate
        collection().updateOne(idObj, json("$addToSet: {field1: 'value'}"));
        assertThat(collection().find(idObj).first())
            .isEqualTo(json("_id: 1, field: 'value', field1: ['value'], field2: ['value2']"));
    }

    @Test
    void testAddToSetEach() {
        collection().insertOne(json("_id: 1"));

        collection().updateOne(json("_id: 1"), addEachToSet("a", List.of(6, 5, 4)));
        assertThat(collection().find()).containsExactly(json("_id: 1, a: [6, 5, 4]"));

        collection().updateOne(json("_id: 1"), addEachToSet("a", List.of(3, 2, 1)));
        assertThat(collection().find()).containsExactly(json("_id: 1, a: [6, 5, 4, 3, 2, 1]"));

        collection().updateOne(json("_id: 1"), addEachToSet("a", List.of(7, 7, 9, 2)));
        assertThat(collection().find()).containsExactly(json("_id: 1, a: [6, 5, 4, 3, 2, 1, 7, 9]"));

        collection().updateOne(json("_id: 1"), addEachToSet("a", List.of(12, 13, 12)));
        assertThat(collection().find()).containsExactly(json("_id: 1, a: [6, 5, 4, 3, 2, 1, 7, 9, 12, 13]"));

        collection().replaceOne(json("_id: 1"), json("_id: 1"));

        collection().updateOne(json("_id: 1"), json("$addToSet: {value: {key: 'x'}}"));
        assertThat(collection().find()).containsExactly(json("_id: 1, value: [{key: 'x'}]"));
    }

    @Test
    void testAddToSetEachRejectsExtraOptions() {
        collection().insertOne(json("_id: 1"));

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$addToSet: {value: {$each: [1, 2, 3], $slice: 2}}")),
            2, "Found unexpected fields after $each in $addToSet: { $each: [ 1, 2, 3 ], $slice: 2 }");

        assertMongoWriteException(() -> collection().updateOne(json("_id: 1"), json("$addToSet: {value: {$each: [1, 2, 3], value: 2}}")),
            2, "Found unexpected fields after $each in $addToSet: { $each: [ 1, 2, 3 ], value: 2 }");

        collection().updateOne(json("_id: 1"), json("$addToSet: {value: {key: 2, $each: [1, 2, 3]}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: [{key: 2, $each: [1, 2, 3]}]"));

        collection().updateOne(json("_id: 1"), json("$addToSet: {value: {$slice: 2, $each: [1, 2, 3]}}"));

        assertThat(collection().find())
            .containsExactly(json("_id: 1, value: [{key: 2, $each: [1, 2, 3]}, {$slice: 2, $each: [1, 2, 3]}]"));

    }

    @Test
    void testPull() {
        Document obj = json("_id: 1");
        collection().insertOne(obj);

        // pull from non-existing field
        collection().updateOne(obj, json("$pull: {field1: 'value2', field2: 'value3'}"));

        assertThat(collection().find(obj).first()).isEqualTo(obj);

        // pull from non-array
        collection().updateOne(obj, set("field", "value"));

        assertMongoWriteException(() -> collection().updateOne(obj, pull("field", "value")),
            2, "Cannot apply $pull to a non-array value");

        // pull standard
        collection().updateOne(obj, json("$set: {field: ['value1', 'value2', 'value1']}"));

        collection().updateOne(obj, pull("field", "value1"));

        assertThat(collection().find(obj).first().get("field")).isEqualTo(List.of("value2"));

        // pull with multiple fields

        collection().updateOne(obj, json("$set: {field1: ['value1', 'value2', 'value1']}"));
        collection().updateOne(obj, json("$set: {field2: ['value3', 'value3', 'value1']}"));

        collection().updateOne(obj, json("$pull: {field1: 'value2', field2: 'value3'}"));

        assertThat(collection().find(obj).first().get("field1")).isEqualTo(List.of("value1", "value1"));
        assertThat(collection().find(obj).first().get("field2")).isEqualTo(List.of("value1"));
    }

    @Test
    void testPullByCondition() {
        collection().insertOne(json("_id: 1, votes: [ 3, 5, 6, 7, 7, 8 ]"));
        collection().updateOne(json("_id: 1"), json("$pull: {votes: {$gte: 6}}"));

        assertThat(collection().find().first()).isEqualTo(json("_id: 1, votes: [3, 5]"));
    }

    @Test
    void testPullDocuments() {
        collection().insertOne(json("_id: 1, results: [{item: 'A', score: 5}, {item: 'B', score: 8, comment: 'foobar'}]"));
        collection().insertOne(json("_id: 2, results: [{item: 'C', score: 8, comment: 'foobar'}, {item: 'B', score: 4}]"));

        collection().updateOne(json(""), json("$pull: {results: {score: 8 , item: 'B'}}"));

        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, results: [{item: 'A', score: 5}]"));
        assertThat(collection().find(json("_id: 2")).first()).isEqualTo(json("_id: 2, results: [{item: 'C', score: 8, comment: 'foobar'}, {item: 'B', score: 4}]"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/20
    @Test
    void testPullLeavesEmptyArray() {
        Document obj = json("_id: 1");
        collection().insertOne(obj);
        collection().updateOne(obj, json("$set: {field: [{'key1': 'value1', 'key2': 'value2'}]}"));
        collection().updateOne(obj, json("$pull: {field: {'key1': 'value1'}}"));

        assertThat(collection().find(obj).first()).isEqualTo(json("_id: 1, field: []"));
    }

    @Test
    void testPullAll() {
        Document obj = json("_id: 1");
        collection().insertOne(obj);
        collection().updateOne(obj, json("$set: {field: 'value'}"));
        assertMongoWriteException(() -> collection().updateOne(obj, json("$pullAll: {field: 'value'}")),
            2, "$pullAll requires an array argument but was given a string");

        collection().updateOne(obj, json("$set: {field1: ['value1', 'value2', 'value1', 'value3', 'value4', 'value3']}"));

        collection().updateOne(obj, json("$pullAll: {field1: ['value1', 'value3']}"));

        assertThat(collection().find(obj).first().get("field1")).isEqualTo(List.of("value2", "value4"));

        assertMongoWriteException(() -> collection().updateOne(obj, json("$pullAll: {field1: 'bar'}")),
            2, "$pullAll requires an array argument but was given a string");
    }

    @Test
    void testPullAllDocuments() {
        collection().insertOne(json("_id: 1, persons: [{id: 1}, {id: 2}, {id: 5}, {id: 5}, {id: 1}, {id: 0}]"));

        collection().updateOne(json("_id: 1"), json("$pullAll: {persons: [{id: 0.0}, {id: 5}]}"));

        assertThat(collection().find(json("")))
            .containsExactly(json("_id: 1, persons: [{id: 1}, {id: 2}, {id: 1}]"));
    }

    @Test
    void testPop() {
        Document object = json("_id: 1");

        collection().insertOne(object);
        collection().updateOne(object, json("$pop: {'foo.bar': 1}"));

        assertThat(collection().find(object).first()).isEqualTo(object);
        collection().updateOne(object, json("$set: {'foo.bar': [1, 2, 3]}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo: {bar: [1, 2, 3]}"));

        collection().updateOne(object, json("$pop: {'foo.bar': 1.0}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo: {bar: [1, 2]}"));

        collection().updateOne(object, json("$pop: {'foo.bar': -1}"));
        assertThat(collection().find(object).first()).isEqualTo(json("_id: 1, foo: {bar: [2]}"));

        assertMongoWriteException(() -> collection().updateOne(object, json("$pop: {'foo.bar': null}")),
            9, "Expected a number in: foo.bar: null");

        assertMongoWriteException(() -> collection().updateOne(object, json("$pop: {'foo.bar': 'x'}")),
            9, "Expected a number in: foo.bar: \"x\"");

        assertMongoWriteException(() -> collection().updateOne(object, json("$pop: {'foo.bar': 2}")),
            9, "$pop expects 1 or -1, found: 2");
    }

    @Test
    void testPullWithInPattern() {

        collection().insertOne(json("_id: 1, tags: ['aa', 'bb', 'ab', 'cc']"));

        collection().updateOne(json("_id: 1"), pullByFilter(in("tags", Pattern.compile("a+"))));

        assertThat(collection().find().first()).isEqualTo(json("_id: 1, tags: ['bb', 'cc']"));
    }

    @Test
    void testPullWithInAnchoredPattern() {

        collection().insertOne(json("_id: 1, tags: ['aa', 'bb', 'ab', 'cc']"));

        collection().updateOne(json("_id: 1"), pullByFilter(in("tags", Pattern.compile("^a+$"))));

        assertThat(collection().find().first()).isEqualTo(json("_id: 1, tags: ['bb', 'ab', 'cc']"));
    }

    @Test
    void testPullWithInNumbers() {

        collection().insertOne(json("_id: 1, values: [1, 2, 2.5, 3.0, 4]"));

        collection().updateOne(json("_id: 1"), pullByFilter(in("values", List.of(2.0, 3, 4L))));

        assertThat(collection().find().first()).isEqualTo(json("_id: 1, values: [1, 2.5]"));
    }

}
