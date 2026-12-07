package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.util.List;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoQueryException;
import com.mongodb.client.MongoCollection;

abstract class ArrayQueryTests {

    abstract MongoCollection<Document> collection();

    @Test
    void testInMatchesArraysAndScalars() {
        collection().insertOne(json("_id: 1, v: [1, 2, 3]"));
        collection().insertOne(json("_id: 2, v: [1, 2]"));
        collection().insertOne(json("_id: 3, v: 50"));
        collection().insertOne(json("_id: 4, v: null"));
        collection().insertOne(json("_id: 5"));

        assertThat(collection().find(json("v: {$in: [[1, 2, 3], 50]}")))
            .containsExactly(
                json("_id: 1, v: [1, 2, 3]"),
                json("_id: 3, v: 50")
            );

        assertThat(collection().find(json("v: {$not: {$in: [[1, 2, 3], 50]}}")))
            .containsExactlyInAnyOrder(
                json("_id: 2, v: [1, 2]"),
                json("_id: 4, v: null"),
                json("_id: 5")
            );

        assertThat(collection().find(json("v: {$not: {$in: [2, 50]}}")))
            .containsExactlyInAnyOrder(
                json("_id: 4, v: null"),
                json("_id: 5")
            );

        assertThat(collection().find(json("v: {$not: {$in: [[1, 2], 50, null]}}")))
            .containsExactly(
                json("_id: 1, v: [1, 2, 3]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/7
    @Test
    void testNinMatchesArrayFields() {
        Document document1 = json("_id: 1, code: 'c1', map: {key1: 'value 1.1', key2: ['value 2.1']}");
        Document document2 = json("_id: 2, code: 'c1', map: {key1: 'value 1.2', key2: ['value 2.2']}");
        Document document3 = json("_id: 3, code: 'c1', map: {key1: 'value 2.1', key2: ['value 2.1']}");
        Document document4 = json("_id: 4, values: [1, 2, 3]");
        Document document5 = json("_id: 5, values: null");

        collection().insertMany(List.of(document1, document2, document3, document4, document5));

        assertThat(collection().find(json("'map.key2': {$nin: ['value 2.2']}")))
            .containsExactly(document1, document3, document4, document5);

        assertThat(collection().find(json("'map.key2': {$not: {$in: ['value 2.2']}}")))
            .containsExactly(document1, document3, document4, document5);

        assertThat(collection().find(json("'map.key2': {$not: {$nin: ['value 2.2']}}")))
            .containsExactly(document2);

        assertThat(collection().find(json("'map.key2': {$not: {$not: {$in: ['value 2.2']}}}")))
            .containsExactly(document2);

        assertThat(collection().find(json("values: {$nin: []}")))
            .containsExactly(document1, document2, document3, document4, document5);

        assertThat(collection().find(json("values: {$nin: [1]}")))
            .containsExactly(document1, document2, document3, document5);

        assertThat(collection().find(json("values: {$nin: [1, 2]}")))
            .containsExactly(document1, document2, document3, document5);

        assertThat(collection().find(json("values: {$nin: [null]}")))
            .containsExactly(document4);
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/215
    @Test
    void testNinMatchesFieldsInArrayElements() {
        collection().insertOne(json("_id: 1, tags: [{'value': 'A'}, {'value': 'D'}]"));
        collection().insertOne(json("_id: 2, tags: [{'value': 'A'}, {'value': 'B'}]"));
        collection().insertOne(json("_id: 3, tags: [{'value': 'A'}, {'value': 'C'}]"));

        assertThat(collection().find(json("'tags.value': {$nin: ['B', 'C']}")))
            .containsExactly(json("_id: 1, tags: [{'value': 'A'}, {'value': 'D'}]"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/220
    @Test
    void testNeMatchesFieldsInArrayElements() {
        collection().insertOne(json("_id: 1, tags: [{'value': 'A'}, {'value': 'D'}]"));
        collection().insertOne(json("_id: 2, tags: [{'value': 'A'}, {'value': 'B'}]"));
        collection().insertOne(json("_id: 3, tags: [{'value': 'A'}, {'value': 'C'}]"));

        assertThat(collection().find(json("'tags.value': {$ne: 'B'}")))
            .containsExactly(
                json("_id: 1, tags: [{'value': 'A'}, {'value': 'D'}]"),
                json("_id: 3, tags: [{'value': 'A'}, {'value': 'C'}]"));
    }

    @Test
    void testAllMatchesFieldsInArrayElements() {
        collection().insertOne(json("a: [{x: 1}, {x: 2}]"));
        collection().insertOne(json("a: [{x: 2}, {x: 3}]"));

        assertThat(collection().countDocuments(json("'a.x': {$all: [1, 2]}"))).isEqualTo(1);
        assertThat(collection().countDocuments(json("'a.x': {$all: [2, 3]}"))).isEqualTo(1);
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/36
    @Test
    void testAllCombinedWithNin() {
        collection().insertOne(json("_id: 1, tags: ['A', 'B']"));
        collection().insertOne(json("_id: 2, tags: ['A', 'D']"));
        collection().insertOne(json("_id: 3, tags: ['A', 'C']"));
        collection().insertOne(json("_id: 4, tags: ['C', 'D']"));

        assertThat(collection().find(json("$and: [{'tags': {$all: ['A']}}, {'tags': {$nin: ['B', 'C']}}]")))
            .containsExactly(json("_id: 2, tags: ['A', 'D']"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/96
    @Test
    void testAllCombinedWithSize() {
        collection().insertOne(json("_id: 1, list: ['A', 'B']"));
        collection().insertOne(json("_id: 2, list: ['A', 'B', 'C']"));

        assertThat(collection().find(json("$and: [{list: {$size: 2}}, {list: {$all: ['A', 'B']}}]}")))
            .containsExactly(json("_id: 1, list: ['A', 'B']"));

        assertThat(collection().find(json("list: {$all: ['A', 'B'], $size: 2}")))
            .containsExactly(json("_id: 1, list: ['A', 'B']"));
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/36
    @Test
    void testAllWithEmptyOperandMatchesNothing() {
        collection().insertOne(json("_id: 1, text: 'TextA', tags: []"));
        collection().insertOne(json("_id: 2, text: 'TextB', tags: []"));
        collection().insertOne(json("_id: 3, text: 'TextA', tags: ['A']"));

        assertThat(collection().find(json("$and: [{'text': 'TextA'}, {'tags': {$all: []}}]"))).isEmpty();
    }

    @Test
    void testAllRequiresEveryValue() {
        // see https://docs.mongodb.com/manual/reference/operator/query/all/
        collection().insertOne(new Document("_id", new ObjectId("5234cc89687ea597eabee675"))
            .append("code", "xyz")
            .append("tags", List.of("school", "book", "bag", "headphone", "appliance"))
            .append("qty", List.of(
                new Document().append("size", "S").append("num", 10).append("color", "blue"),
                new Document().append("size", "M").append("num", 45).append("color", "blue"),
                new Document().append("size", "L").append("num", 100).append("color", "green")
            )));

        collection().insertOne(new Document("_id", new ObjectId("5234cc8a687ea597eabee676"))
            .append("code", "abc")
            .append("tags", List.of("appliance", "school", "book"))
            .append("qty", List.of(
                new Document().append("size", "6").append("num", 100).append("color", "green"),
                new Document().append("size", "6").append("num", 50).append("color", "blue"),
                new Document().append("size", "8").append("num", 100).append("color", "brown")
            )));

        collection().insertOne(new Document("_id", new ObjectId("5234ccb7687ea597eabee677"))
            .append("code", "efg")
            .append("tags", List.of("school", "book"))
            .append("qty", List.of(
                new Document().append("size", "S").append("num", 10).append("color", "blue"),
                new Document().append("size", "M").append("num", 100).append("color", "blue"),
                new Document().append("size", "L").append("num", 100).append("color", "green")
            )));

        collection().insertOne(new Document("_id", new ObjectId("52350353b2eff1353b349de9"))
            .append("code", "ijk")
            .append("tags", List.of("electronics", "school"))
            .append("qty", List.of(
                new Document().append("size", "M").append("num", 100).append("color", "green")
            )));

        assertThat(collection().find(json("tags: {$all: ['appliance', 'school', 'book']}")))
            .extracting(d -> d.get("_id"))
            .containsExactly(new ObjectId("5234cc89687ea597eabee675"), new ObjectId("5234cc8a687ea597eabee676"));
    }

    @Test
    void testElemMatchOnScalarArray() {
        collection().insertOne(json("_id: 1, results: [82, 85, 88]"));
        collection().insertOne(json("_id: 2, results: [75, 88, 89]"));

        assertThat(collection().find(json("results: {$elemMatch: {$gte: 80, $lt: 85}}")))
            .containsExactly(json("_id: 1, results: [82, 85, 88]"));
    }

    @Test
    void testElemMatchOnDocumentArray() {
        collection().insertOne(json("_id: 1, results: [{product: 'abc', score: 10}, {product: 'xyz', score: 5}]"));
        collection().insertOne(json("_id: 2, results: [{product: 'abc', score:  9}, {product: 'xyz', score: 7}]"));
        collection().insertOne(json("_id: 3, results: [{product: 'abc', score:  7}, {product: 'xyz', score: 8}]"));

        assertThat(collection().find(json("results: {$elemMatch: {product: 'xyz', score: {$gte: 8}}}")))
            .containsExactlyInAnyOrder(
                json("_id: 3, results: [{product: 'abc', score:  7}, {product: 'xyz', score: 8}]")
            );

        assertThat(collection().find(json("results: {$elemMatch: {product: 'xyz'}}}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, results: [{product: 'abc', score: 10}, {product: 'xyz', score: 5}]"),
                json("_id: 2, results: [{product: 'abc', score:  9}, {product: 'xyz', score: 7}]"),
                json("_id: 3, results: [{product: 'abc', score:  7}, {product: 'xyz', score: 8}]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/42
    @Test
    void testElemMatchWithLogicalOperators() {
        collection().insertOne(json("_id: 1, languages: [{key: 'C'}, {key: 'Java'}]"));
        collection().insertOne(json("_id: 2, languages: [{key: 'Python'}]"));
        collection().insertOne(json("_id: 3, languages: [{key: 'C++'}, {key: 'C'}]"));

        assertThat(collection().find(json("languages: {$elemMatch: {$or: [{key: 'C'}, {key: 'C++'}]}}")))
            .containsExactly(
                json("_id: 1, languages: [{key: 'C'}, {key: 'Java'}]"),
                json("_id: 3, languages: [{key: 'C++'}, {key: 'C'}]")
            );

        assertThat(collection().find(json("languages: {$elemMatch: {$and: [{key: 'Java'}, {key: {$ne: 'Python'}}]}}")))
            .containsExactly(
                json("_id: 1, languages: [{key: 'C'}, {key: 'Java'}]")
            );

        assertThat(collection().find(json("languages: {$elemMatch: {$nor: [{key: 'C'}, {key: 'C++'}, {key: 'Java'}]}}")))
            .containsExactly(
                json("_id: 2, languages: [{key: 'Python'}]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/97
    @Test
    void testAllWithElemMatchAndSize() {
        collection().insertOne(json("_id: 1, list: [{aa: 'bb'}, {cc: 'dd'}]"));
        collection().insertOne(json("_id: 2, list: [{aa: 'bb'}, {cc: 'ee'}]"));
        collection().insertOne(json("_id: 3, list: [{cc: 'dd'}]"));
        collection().insertOne(json("_id: 4"));
        collection().insertOne(json("_id: 5, list: []"));
        collection().insertOne(json("_id: 6, list: [{aa: 'bb'}, {cc: 'dd'}, {ee: 'ff'}]"));
        collection().insertOne(json("_id: 7, list: {aa: 'bb'}"));

        assertThat(collection().find(json("list: {$all: [{$elemMatch: {aa: 'bb'}}, {$elemMatch: {cc: 'dd'}}], $size: 2}")))
            .containsExactly(json("_id: 1, list: [{aa: 'bb'}, {cc: 'dd'}]"));

        assertThat(collection().find(json("list: {$size: 2, $all: [{$elemMatch: {aa: 'bb'}}, {$elemMatch: {cc: 'dd'}}]}")))
            .containsExactly(json("_id: 1, list: [{aa: 'bb'}, {cc: 'dd'}]"));

        assertThat(collection().find(json("list: {$all: [{$elemMatch: {aa: 'bb'}}], $size: 2}")))
            .containsExactly(
                json("_id: 1, list: [{aa: 'bb'}, {cc: 'dd'}]"),
                json("_id: 2, list: [{aa: 'bb'}, {cc: 'ee'}]")
            );

        assertThat(collection().find(json("list: {$all: [{$elemMatch: {$and: [{aa: {$ne: 'bb'}}, {cc: {$ne: 'dd'}}]}}]}")))
            .containsExactly(
                json("_id: 2, list: [{aa: 'bb'}, {cc: 'ee'}]"),
                json("_id: 6, list: [{aa: 'bb'}, {cc: 'dd'}, {ee: 'ff'}]")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/51
    @Test
    void testElemMatchRequiresAnArray() {
        collection().insertOne(json("_id: 1, materials: [{materialId: 'A'}, {materialId: 'B'}, {materialId: 'C'}]"));
        collection().insertOne(json("_id: 2, materials: [{materialId: 'B'}]"));
        collection().insertOne(json("_id: 3, materials: []"));
        collection().insertOne(json("_id: 4"));
        collection().insertOne(json("_id: 5, materials: 'ABC'"));
        collection().insertOne(json("_id: 6, materials: {materialId: 'A'}"));

        assertThat(collection().find(json("materials: {$elemMatch: {materialId: 'A'}}")))
            .containsExactly(json("_id: 1, materials: [{materialId: 'A'}, {materialId: 'B'}, {materialId: 'C'}]"));
    }

    @Test
    void testElemMatchRejectsNonDocumentOperand() {
        collection().insertOne(json("_id: 1, results: [ 82, 85, 88 ]"));

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("results: {$elemMatch: [ 85 ]}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): '$elemMatch needs an Object'");

        assertThatExceptionOfType(MongoQueryException.class)
            .isThrownBy(() -> collection().find(json("results: {$elemMatch: 1}")).first())
            .withMessageStartingWith("Command execution failed on MongoDB server with error 2 (BadValue): '$elemMatch needs an Object'");
    }

}
