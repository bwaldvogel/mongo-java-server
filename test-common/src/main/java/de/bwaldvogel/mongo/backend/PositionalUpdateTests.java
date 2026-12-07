package de.bwaldvogel.mongo.backend;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.set;
import static de.bwaldvogel.mongo.backend.AbstractBackendTest.assertMongoWriteException;
import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;

abstract class PositionalUpdateTests {

    abstract MongoCollection<Document> collection();

    @Test
    void testRejectPositionalWithoutMatch() {
        collection().insertOne(json(""));
        assertMongoWriteException(() -> collection().updateOne(json(""), json("$set: {'a.$.b': 1}")),
            2, "The positional operator did not find the match needed from the query.");
    }

    @Test
    void testRejectMultiplePositionalOperators() {
        collection().insertOne(json("a: {b: {c: 1}}"));
        assertMongoWriteException(() -> collection().updateOne(json("'a.b.c': 1"), json("$set: {'a.$.b.$.c': 1}")),
            2, "Too many positional (i.e. '$') elements found in path 'a.$.b.$.c'");
    }

    @Test
    void testUpdateMatchingElement() {

        collection().insertOne(json("_id: 1, a: [{x: 1, y: 1}, {x: 2, y: 2}, {x: 3, y: 3}]"));

        collection().updateOne(json("'a.x': 2"), json("$inc: {'a.$.y': 1}"));

        assertThat(collection().find(json("'a.x': 2")).first()).isEqualTo(json("_id: 1, a: [{x: 1, y: 1}, {x: 2, y: 3}, {x: 3, y: 3}]"));

        collection().insertOne(json("'array': [{'123a': {'name': 'old'}}]"));
        assertThat(collection().find(json("'array.123a.name': 'old'")).first()).isNotNull();
        collection().updateOne(json("'array.123a.name': 'old'"), json("$set: {'array.$.123a.name': 'new'}"));
        assertThat(collection().find(json("'array.123a.name': 'new'")).first()).isNotNull();
        assertThat(collection().find(json("'array.123a.name': 'old'")).first()).isNull();
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/85
    @Test
    void testUpdateMultipleFieldsInMatchingElement() {
        collection().insertOne(json("_id: 1, a: [{x: 1, y: 1}, {x: 2, y: 2}, {x: 3, y: 3}]"));

        collection().updateOne(json("'a.x': 2"),
            json("$inc: {'a.$.y': 1, 'a.$.x': 1}, $set: {'a.$.foo': 1, 'a.$.foo2': 1}"));

        assertThat(collection().find(json("")))
            .containsExactly(json("_id: 1, a: [{x: 1, y: 1}, {x: 3, y: 3, foo: 1, foo2: 1}, {x: 3, y: 3}]"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/113
    @Test
    void testUpdateFirstMatchingElementPerDocument() {
        collection().insertOne(json("_id: 1, grades: [{id: 1, value: 90}]"));
        collection().insertOne(json("_id: 2, grades: [{id: 1, value: 85}, {id: 2, value: 80}, {id: 3, value: 80}]"));
        collection().insertOne(json("_id: 3, grades: [{id: 1, value: 50}, {id: 1, value: 80}]"));
        collection().insertOne(json("_id: 4"));

        collection().updateMany(json("'grades.value': 80"), json("$set: {'grades.$.value': 82, 'grades.$.changed': true}"));

        assertThat(collection().find().sort(json("_id: 1")))
            .containsExactly(
                json("_id: 1, grades: [{id: 1, value: 90}]"),
                json("_id: 2, grades: [{id: 1, value: 85}, {id: 2, value: 82, changed: true}, {id: 3, value: 80}]"),
                json("_id: 3, grades: [{id: 1, value: 50}, {id: 1, value: 82, changed: true}]"),
                json("_id: 4")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/232
    @Test
    void testMatchElementByObjectId() {
        collection().insertOne(json("_id: 1")
            .append("myArray", List.of(new Document("_id", new ObjectId(123, 456)))));

        UpdateResult updateResult = collection().updateOne(
            and(eq("_id", 1), eq("myArray._id", new ObjectId(123, 456))),
            set("myArray.$.name", "new name")
        );

        assertThat(updateResult.getMatchedCount()).isEqualTo(1);
        assertThat(updateResult.getModifiedCount()).isEqualTo(1);
        assertThat(updateResult.getUpsertedId()).isNull();

        assertThat(collection().find())
            .containsExactly(json("_id: 1")
                .append("myArray", List.of(
                    new Document("_id", new ObjectId(123, 456))
                        .append("name", "new name")
                )));
    }

    @Test
    void testUpdateMatchingScalarElement() {
        collection().insertOne(json("_id: 1"));
        collection().insertOne(json("_id: 2, x: [1, 2, 3]"));
        collection().insertOne(json("_id: 3, x: 99"));

        collection().updateMany(json("x: 2"), json("$inc: {'x.$': 1}"));

        assertThat(collection().find().sort(json("_id: 1")))
            .containsExactly(
                json("_id: 1"),
                json("_id: 2, x: [1, 3, 3]"),
                json("_id: 3, x: 99")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/60
    @Test
    void testFindOneAndUpdateWithArrayFilters() {
        collection().insertOne(json("_id: 1, grades: [95, 102, 90, 150]"));
        collection().insertOne(json("_id: 2, values: [[1, 2, 3], 'other']"));
        collection().insertOne(json("_id: 3, a: {b: [1, 2, 3]}"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[element]': 'abc'}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$gte: 100}"))));

        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, grades: [95, 'abc', 90, 'abc']"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$unset: {'grades.$[element]': 1}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: 'abc'"))));

        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, grades: [95, null, 90, null]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$inc: {'grades.$[element]': 1}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: 90"))));

        assertThat(collection().find(json("_id: 1")).first()).isEqualTo(json("_id: 1, grades: [95, null, 91, null]"));

        collection().findOneAndUpdate(
            json("_id: 2"),
            json("$pull: {'values.$[element]': 2}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$type: 'array'}"))));

        assertThat(collection().find(json("_id: 2")).first())
            .isEqualTo(json("_id: 2, values: [[1, 3], 'other']"));

        collection().findOneAndUpdate(
            json("_id: 3"),
            json("$mul: {'a.b.$[element]': 10}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: 2"))));

        assertThat(collection().find(json("_id: 3")).first())
            .isEqualTo(json("_id: 3, a: {b: [1, 20, 3]}"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/60
    @Test
    void testUpdateManyWithArrayFilters() {
        collection().insertOne(json("_id: 1, values: [9, 102, 90, 150]"));
        collection().insertOne(json("_id: 2, values: [1, 2, 3, 50]"));

        collection().updateMany(
            json(""),
            json("$set: {'values.$[x]': 20}"),
            new UpdateOptions().arrayFilters(List.of(json("x: {$gt: 20}")))
        );

        assertThat(collection().find(json("")))
            .containsExactly(
                json("_id: 1, values: [9, 20, 20, 20]"),
                json("_id: 2, values: [1, 2, 3, 20]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/60
    @Test
    void testUpdateOneWithArrayFilter() {
        collection().insertOne(json("_id: 1, values: [{name: 'A', active: false}, {name: 'B', active: false}]"));

        collection().updateOne(json("_id: 1"),
            json("$set: {'values.$[elem].active': true}"),
            new UpdateOptions().arrayFilters(List.of(json("'elem.name': {$in: ['A']}")))
        );

        assertThat(collection().find(json("")))
            .containsExactly(
                json("_id: 1, values: [{name: 'A', active: true}, {name: 'B', active: false}]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/60
    @Test
    void testUpsertWithArrayFilters() {
        collection().updateOne(
            json("_id: 1, values: [0, 1]"),
            json("$set: {'values.$[x]': 20}"),
            new UpdateOptions()
                .upsert(true)
                .arrayFilters(List.of(json("x: 0")))
        );

        assertThat(collection().find(json("")))
            .containsExactly(
                json("_id: 1, values: [20, 1]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/60
    @Test
    void testMultipleArrayFilters() {
        collection().insertOne(json("_id: 1, values: [9, 102, 90, 150]"));
        collection().insertOne(json("_id: 2, values: [1, 2, 30, 50]"));

        collection().updateMany(
            json(""),
            json("$set: {'values.$[tooLow]': 10, 'values.$[tooHigh]': 40}"),
            new UpdateOptions().arrayFilters(List.of(
                json("tooLow: {$lte: 10}"),
                json("tooHigh: {$gt: 40}")
            ))
        );

        assertThat(collection().find(json("")))
            .containsExactly(
                json("_id: 1, values: [10, 40, 40, 40]"),
                json("_id: 2, values: [10, 10, 30, 40]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/86
    @Test
    void testMultipleComplexArrayFilters() {
        collection().insertOne(json("_id: 1, products: [" +
            "{id: 1, charges: [" +
            "{type: 'A', min: 0, max: 1}, " +
            "{type: 'A', min: 0, max: 2}, " +
            "{type: 'B', min: 0, max: 1}, " +
            "]}, " +
            "{id: 2, charges: [{type: 'A', min: 0, max: 1}, ]}, " +
            "]"));

        collection().updateMany(
            json(""),
            json("$set: {'products.$[product].charges.$[charge].amount': 10}"),
            new UpdateOptions().arrayFilters(List.of(
                json("'product.id': 1"),
                json("'charge.type': 'A', 'charge.min': 0, 'charge.max': 2")
            ))
        );

        assertThat(collection().find(json("")))
            .containsExactly(
                json("_id: 1, products: [" +
                    "{id: 1, charges: [" +
                    "{type: 'A', min: 0, max: 1}, " +
                    "{type: 'A', min: 0, max: 2, amount: 10}, " +
                    "{type: 'B', min: 0, max: 1}, " +
                    "]}, " +
                    "{id: 2, charges: [{type: 'A', min: 0, max: 1}, ]}, " +
                    "]")
            );
    }

    @Test
    void testRejectInvalidArrayFilters() {
        collection().insertOne(json("_id: 1, grades: 'abc', a: {b: 123}"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$gte: 100}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): 'The array filter for identifier 'element' was not used in the update { $set: { grades: \"abc\" } }'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(
                    json("element: {$gte: 100}"),
                    json("element: {$lt: 100}")
                ))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): 'Found multiple array filters with the same top-level field name element'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades.$[element]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("a: {$gte: 100}, b: {$gte: 100}, c: {$gte: 10}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): 'Error parsing array filter :: caused by :: Expected a single top-level field name, found 'a' and 'b'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades.$[element]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): 'Cannot use an expression without a top-level field name in arrayFilters'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades.$[element]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$gte: 100}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply array updates to non-array element grades: \"abc\"'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'$[element]': 10}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: 2")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Cannot have array filter identifier (i.e. '$[<id>]') element in the first position in path '$[element]'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades.subGrades.$[element]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$gte: 100}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "The path 'grades.subGrades' must exist in the document in order to apply array updates.'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades.$[some value]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("'some value': {$gte: 100}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Error parsing array filter :: caused by :: " +
                "The top-level field name must be an alphanumeric string beginning with a lowercase letter, found 'some value''");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'a.b.$[x]': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("x: {$gte: 100}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply array updates to non-array element b: 123'");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("'a.b': 10, b: 12")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): " +
                "'Error parsing array filter :: caused by :: " +
                "Expected a single top-level field name, found 'a' and 'b''");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'grades': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(
                    json("'a.b': 10"),
                    json("'a.c': 10")
                ))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 9 (FailedToParse): " +
                "'Found multiple array filters with the same top-level field name a'");
    }

    @Test
    void testRejectInvalidArrayFilterPaths() {
        collection().insertOne(json("_id: 1, grades: 'abc', a: {b: [1, 2, 3]}"));
        collection().insertOne(json("_id: 2, grades: 'abc', a: {b: [{c: 1}, {c: 2}, {c: 3}]}"));
        collection().insertOne(json("_id: 3, grades: 'abc', a: {b: [[[1, 2], [3, 4]]]}"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'a.b.$[x].c': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("x: {$gt: 1}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28 (PathNotViable): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot create field 'c' in element {1: 2}");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$set: {'a.b.$[x].c.d': 'abc'}"),
                new FindOneAndUpdateOptions().arrayFilters(List.of(json("x: {$gt: 1}")))))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28 (PathNotViable): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot create field 'c' in element {1: 2}");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 2"),
                json("$set: {'a.b.$[].c.$[]': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply array updates to non-array element c: 1");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 3"),
                json("$set: {'a.b.$[].0.c': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28 (PathNotViable): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot create field 'c' in element {0: [ 1, 2 ]}");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 3"),
                json("$set: {'a.b.$[].0.$[].c': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28 (PathNotViable): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot create field 'c' in element {0: 1}");
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/82
    @Test
    void testUpdateAllElements() {
        collection().insertOne(json("_id: 1, grades: [95, 102, 90, 150]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$inc: {'grades.$[]': -10}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [85, 92, 80, 140]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[]': 'abc'}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: ['abc', 'abc', 'abc', 'abc']"));
    }

    @Test
    void testUpdateAllElementsIncludingNull() {
        collection().insertOne(json("_id: 1, grades: [1, 2, null, 3]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[]': 'abc'}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: ['abc', 'abc', 'abc', 'abc']"));
    }

    @Test
    void testAllElementsWithNestedArrayFilter() {
        collection().insertOne(json("_id: 1, grades: [{x: [1, 2, 3]}, {x: [3, 4, 5]}, {x: [1, 2, 3]}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$inc: {'grades.$[].x.$[element]': 1}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("element: {$gte: 3}"))));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [{x: [1, 2, 4]}, {x: [4, 5, 6]}, {x: [1, 2, 4]}]"));
    }

    @Test
    void testUpdateFieldsInAllElements() {
        collection().insertOne(json("_id: 1, grades: [{value: 20}, {value: 30}, {value: 40}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$inc: {'grades.$[].value': 10}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [{value: 30}, {value: 40}, {value: 50}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[].value': 10}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [{value: 10}, {value: 10}, {value: 10}]"));
    }

    @Test
    void testRejectInvalidAllElementPaths() {
        collection().insertOne(json("_id: 1, a: {b: [1, 2, 3]}"));
        collection().insertOne(json("_id: 2, a: {b: 5}"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$set: {'a.$[]': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply array updates to non-array element a: { b: [ 1, 2, 3 ] }");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 2"), json("$set: {'a.b.$[]': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply array updates to non-array element b: 5");

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 1"), json("$set: {'a.b.$[].c': 'abc'}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 28 (PathNotViable): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "Cannot create field 'c' in element {0: 1}");
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/82
    @Test
    void testUpsertWithAllElements() {
        Document result = collection().findOneAndUpdate(json("_id: 1, a: [5, 8]"), json("$set: {'a.$[]': 1}"),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));

        assertThat(result).isEqualTo(json("_id: 1, a: [1, 1]"));
    }

    @Test
    void testArrayFilterWithAllElementsOrArrayIndex() {
        collection().insertOne(json("_id: 1, grades: [{value: 10, x: [1, 2]}, {value: 20, x: [3, 4]}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[element].x.$[]': 'abc'}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("'element.value': {$gt: 10}"))));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [{value: 10, x: [1, 2]}, {value: 20, x: ['abc', 'abc']}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.0.x.$[element]': 'abc'}"),
            new FindOneAndUpdateOptions().arrayFilters(List.of(json("'element': {$gt: 1}"))));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [{value: 10, x: [1, 'abc']}, {value: 20, x: ['abc', 'abc']}]"));
    }

    @Test
    void testIncrementAllElementsInNestedArrays() {
        collection().insertOne(json("_id: 1, grades: [[1, 2], [3, 4]]"));
        collection().insertOne(json("_id: 2, grades: [{c: [1, 2]}, {c: [3, 4]}]"));
        collection().insertOne(json("_id: 3, grades: [{c: [1, 2]}, {c: [3, 4]}, {d: [5, 6]}]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$inc: {'grades.$[].$[]': 1}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [[2, 3], [4, 5]]"));

        collection().findOneAndUpdate(
            json("_id: 2"),
            json("$inc: {'grades.$[].c.$[]': 1}"));

        assertThat(collection().find(json("_id: 2")).first())
            .isEqualTo(json("_id: 2, grades: [{c: [2, 3]}, {c: [4, 5]}]"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(json("_id: 3"), json("$inc: {'grades.$[].c.$[]': 1}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): " +
                "'Plan executor error during findAndModify :: caused by :: " +
                "The path 'grades.2.c' must exist in the document in order to apply array updates.");
    }

    @Test
    void testSetAllElementsInNestedArrays() {
        collection().insertOne(json("_id: 1, grades: [[1, 2], [3, 4]]"));

        collection().findOneAndUpdate(
            json("_id: 1"),
            json("$set: {'grades.$[].$[]': 1}"));

        assertThat(collection().find(json("_id: 1")).first())
            .isEqualTo(json("_id: 1, grades: [[1, 1], [1, 1]]"));
    }

    @Test
    void testRejectIncrementOfNestedArrays() {
        collection().insertOne(json("_id: 1, grades: [[[1, 2], [3, 4]], [[4, 5], [2, 3]]]"));

        assertThatExceptionOfType(MongoCommandException.class)
            .isThrownBy(() -> collection().findOneAndUpdate(
                json("_id: 1"),
                json("$inc: {'grades.$[].$[]': 1}")))
            .withMessageStartingWith("Command execution failed on MongoDB server with error 14 (TypeMismatch): '" +
                "Plan executor error during findAndModify :: caused by :: " +
                "Cannot apply $inc to a value of non-numeric type. {_id: 1} has the field '0' of non-numeric type array");
    }

}
