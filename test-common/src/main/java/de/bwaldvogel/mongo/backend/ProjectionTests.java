package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoQueryException;
import com.mongodb.client.MongoCollection;

abstract class ProjectionTests {

    abstract MongoCollection<Document> collection();

    @Test
    void testIncludeFields() {
        collection().insertOne(json("foo: 'bar'"));
        collection().insertOne(json("foo: null"));

        Document obj = collection().find(json("")).projection(json("foo: 1")).first();
        assertThat(obj).containsOnlyKeys("_id", "foo");

        obj = collection().find(json("foo: 'bar'")).projection(json("_id: 1")).first();
        assertThat(obj).containsOnlyKeys("_id");

        obj = collection().find(json("foo: null")).projection(json("_id: 0, foo: 1")).first();
        assertThat(obj).isEqualTo(json("foo: null"));

        obj = collection().find(json("foo: 'bar'")).projection(json("_id: 0, foo: 1")).first();
        assertThat(obj).containsOnlyKeys("foo");
    }

    @Test
    void testIncludeNestedFields() {
        collection().insertOne(json("_id: 1, index: false, foo: {a: 'a1', b: 0}"));
        collection().insertOne(json("_id: 2, foo: {a: null, b: null}"));
        Document obj = collection().find(json("_id: 1")).projection(json("'foo.a': 1, 'foo.b': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, foo: {a: 'a1', b: 0}"));

        obj = collection().find(json("_id: 1")).projection(json("'foo.a': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, foo: {a: 'a1'}"));

        obj = collection().find(json("_id: 1")).projection(json("'foo.a': 1, index: 1, _id: 0")).first();
        assertThat(obj).isEqualTo(json("foo: {a: 'a1'}, index: false"));

        obj = collection().find(json("_id: 1")).projection(json("foo: 1, _id: 0")).first();
        assertThat(obj).isEqualTo(json("foo: {a: 'a1', b: 0}"));

        obj = collection().find(json("_id: 1")).projection(json("'foo.a.b.c.d': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, foo: {}"));

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("'foo..': 1")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 40353 (Location40353): 'FieldPath must not end with a '.'.'");

        obj = collection().find(json("_id: 2")).projection(json("'foo.a.b': 1, 'foo.b': 1, 'foo.c.d': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 2, foo: {b: null}"));

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 2")).projection(json("'foo.a.b': 1, 'foo.b': 1, 'foo.c': 1, 'foo.c.d': 1")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 31249 (Location31249): 'Path collision at foo.c.d remaining portion c.d'");

        obj = collection().find(json("_id: 2")).projection(json("'foo.a': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 2, foo: {a: null}"));

        obj = collection().find(json("_id: 2")).projection(json("'foo.c': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 2, foo: {}"));
    }

    @Test
    void testIncludeFieldsInArray() {
        collection().insertOne(json("_id: 1, values: [1, 2, {x: 100, y: 10}, {x: 200}]"));

        Document obj = collection().find(json("_id: 1")).projection(json("'values.0': 1, 'values.x': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, values: [{x: 100}, {x: 200}]"));

        obj = collection().find(json("_id: 1")).projection(json("'values.y': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, values: [{y: 10}, {}]"));

        obj = collection().find(json("_id: 1")).projection(json("'values.x': 1, 'values.y': 1")).first();
        assertThat(obj).isEqualTo(json("_id: 1, values: [{x: 100, y: 10}, {x: 200}]"));
    }

    @Test
    void testNestedProjectionOnMissingField() {
        collection().insertOne(json("_id: 1"));

        assertThat(collection().find(json("_id: 1")).projection(json("values: {x: 1}")).first())
            .isEqualTo(json("_id: 1"));

        assertThat(collection().find(json("_id: 1")).projection(json("values: {x: 1, y: 1}")).first())
            .isEqualTo(json("_id: 1"));
    }

    @Test
    void testExcludeId() {
        collection().insertOne(json("_id: 1, order:1, visits: 2"));

        Document document = collection().find(json("")).projection(json("_id: 0")).first();
        assertThat(document).isEqualTo(json("order:1, visits:2"));
    }

    @Test
    void testExcludeOneField() {
        Document obj = json("_id: 1, order:1, visits: 2, eid: 12345");
        collection().insertOne(obj);

        Document document = collection().find(new Document()).projection(json("visits: 0")).first();
        assertThat(document).isEqualTo(json("_id: 1, order:1, eid: 12345"));
    }

    @Test
    void testExcludeTwoFields() {
        Document obj = json("_id: 1, order:1, visits: 2, eid: 12345");
        collection().insertOne(obj);

        Document document = collection().find(new Document()).projection(json("visits: 0, eid: 0")).first();
        assertThat(document).isEqualTo(json("_id: 1, order:1"));
    }

    @Test
    void testRejectMixedInclusionAndExclusion() {
        Document obj = json("_id: 1, order:1, visits: 2, eid: 12345");
        collection().insertOne(obj);

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(new Document()).projection(json("visits: 0, eid: 1")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 31253 (Location31253): " +
                "'Cannot do inclusion on field eid in exclusion projection'");
    }

    @Test
    void testElemMatch() {
        collection().insertOne(json("_id: 1, zipcode: 63109, students: [{name: 'john'}, {name: 'jess'}, {name: 'jeff'}]"));
        collection().insertOne(json("_id: 2, zipcode: 63110, students: [{name: 'ajax'}, {name: 'achilles'}]"));
        collection().insertOne(json("_id: 3, zipcode: 63109, students: [{name: 'ajax'}, {name: 'achilles'}]"));
        collection().insertOne(json("_id: 4, zipcode: 63109, students: [{name: 'barney'}]"));
        collection().insertOne(json("_id: 5, zipcode: 63109, students: [1, 2, 3]"));
        collection().insertOne(json("_id: 6, zipcode: 63109, students: {name: 'achilles'}"));

        Document query = json("zipcode: 63109");
        Document projection = json("students: {$elemMatch: {name: 'achilles'}}");

        assertThat(collection().find(query).projection(projection))
            .containsExactlyInAnyOrder(
                json("_id: 1"),
                json("_id: 3, students: [{name: 'achilles'}]"),
                json("_id: 4"),
                json("_id: 5"),
                json("_id: 6")
            );
    }

    @Test
    void testElemMatchReturnsFirstMatchingElement() {
        collection().insertOne(json("_id: 1, zipcode: 63109," +
            " students: [" +
            "              {name: 'john', school: 102, age: 10}," +
            "              {name: 'jess', school: 102, age: 11}," +
            "              {name: 'jeff', school: 108, age: 15}" +
            "           ]"));

        collection().insertOne(json("_id: 2, zipcode: 63110," +
            " students: [" +
            "              {name: 'ajax', school: 100, age: 7}," +
            "              {name: 'achilles', school: 100, age: 8 }" +
            "           ]"));

        collection().insertOne(json("_id: 3, zipcode: 63109," +
            " students: [" +
            "              {name: 'ajax', school: 100, age: 7}," +
            "              {name: 'achilles', school: 100, age: 8}" +
            "           ]"));

        collection().insertOne(json("_id: 4, zipcode: 63109," +
            " students: [" +
            "              {name: 'barney', school: 102, age: 7}" +
            "           ]"));

        assertThat(collection().find(json("zipcode: 63109")).projection(json("students: {$elemMatch: {school: 102}}}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, students: [{name: 'john', school: 102, age: 10}]"),
                json("_id: 3"),
                json("_id: 4, students: [{name: 'barney', school: 102, age: 7}]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/104
    @Test
    void testPositionalOperatorWithElemMatch() {
        collection().insertOne(json("_id: 1, states: [{state: 'A', key: 'abc'}, {state: 'B', key: 'efg'}]"));
        collection().insertOne(json("_id: 2, states: [{state: 'B', key: 'abc'}, {state: 'B', key: 'efg'}]"));

        assertThat(collection().find(json("states: {$elemMatch: {state: {$eq: 'A'}, key: {$eq: 'abc'}}}")).
            projection(json("'states.$': 1")))
            .containsExactly(json("_id: 1, states: [{state: 'A', key: 'abc'}]"));
    }

    @Test
    void testExcludeNestedFieldInArray() {
        collection().insertOne(json("_id: 1, states: [{state: 'A', key: 'abc'}, {state: 'B', key: 'efg'}]"));
        collection().insertOne(json("_id: 2, states: [{state: 'B', key: 'abc'}, {state: 'B', key: 'efg'}]"));

        assertThat(collection().find().
            projection(json("{'states.key': 0}")))
            .containsExactly(
                json("_id: 1, states: [{state: 'A'}, {state: 'B'}]"),
                json("_id: 2, states: [{state: 'B'}, {state: 'B'}]")
            );

        //And check we didn't mess up any data in the process!
        assertThat(collection().find())
            .containsExactly(
                json("_id: 1, states: [{state: 'A', key: 'abc'}, {state: 'B', key: 'efg'}]"),
                json("_id: 2, states: [{state: 'B', key: 'abc'}, {state: 'B', key: 'efg'}]")
            );

    }

    @Test
    void testSlice() {
        collection().insertOne(json("_id: 1, values: ['a', 'b', 'c', 'd', 'e']"));
        collection().insertOne(json("_id: 2, values: 'xyz'"));

        assertThat(collection().find(json("_id: 1")).projection(json("values: {$slice: 1}")))
            .containsExactly(json("_id: 1, values: ['a']"));

        assertThat(collection().find(json("_id: 1")).projection(json("values: {$slice: [0, 2]}")))
            .containsExactly(json("_id: 1, values: ['a', 'b']"));

        assertThat(collection().find(json("_id: 1")).projection(json("values: {$slice: [-3, 2]}")))
            .containsExactly(json("_id: 1, values: ['c', 'd']"));

        assertThat(collection().find(json("_id: 2")).projection(json("values: {$slice: 1}")))
            .containsExactly(json("_id: 2, values: 'xyz'"));

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: ['a', 'b']}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28724 (Location28724): " +
                "'First argument to $slice must be an array, but is of type: string'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: ['xyz', 2]}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28724 (Location28724): " +
                "'First argument to $slice must be an array, but is of type: string'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: [1, 0]}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28724 (Location28724): " +
                "'First argument to $slice must be an array, but is of type: int'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: [1, 'xyz']}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28724 (Location28724): " +
                "'First argument to $slice must be an array, but is of type: int'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: [1, 2, 3]}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28724 (Location28724): " +
                "'First argument to $slice must be an array, but is of type: int'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("_id: 1")).projection(json("values: {$slice: 'abc'}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28667 (Location28667): " +
                "'Invalid $slice syntax. The given syntax { $slice: \"abc\" } did not match the find() syntax because :: " +
                "Location31273: $slice only supports numbers and [skip, limit] arrays :: " +
                "The given syntax did not match the expression $slice syntax. :: caused by :: " +
                "Expression $slice takes at least 2 arguments, and at most 3, but 1 were passed in.'");
    }

}
