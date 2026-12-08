package de.bwaldvogel.mongo.backend;

import static com.mongodb.client.model.Filters.exists;
import static com.mongodb.client.model.Filters.in;
import static de.bwaldvogel.mongo.backend.AbstractTest.assertThat;
import static de.bwaldvogel.mongo.backend.TestUtils.json;

import java.util.List;

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import com.mongodb.client.MongoCollection;

abstract class FieldPresenceQueryTests {

    abstract MongoCollection<Document> collection();

    @Test
    void testNullMatchesMissingField() {
        Document object = json("_id: 1");
        collection().insertOne(object);
        assertThat(collection().find(json("foo: null")).first()).isEqualTo(object);
    }

    @Test
    void testNullMatchesNullOrMissingField() {
        collection().insertOne(json("_id: 1, x: null"));
        collection().insertOne(json("_id: 2"));
        collection().insertOne(json("_id: 3, x: 123"));

        assertThat(collection().find(json("x: null")))
            .containsExactlyInAnyOrder(
                json("_id: 1, x: null"),
                json("_id: 2")
            );
    }

    // https://github.com/foursquare/fongo/pull/26
    // http://stackoverflow.com/questions/12403240/storing-null-vs-not-storing-the-key-at-all-in-mongodb
    @Test
    void testNullEqualityAndExistsFalse() {

        collection().insertOne(json("name: 'jon', group: 'group1'"));
        collection().insertOne(json("name: 'leo', group: 'group1'"));
        collection().insertOne(json("name: 'neil1', group: 'group2'"));
        collection().insertOne(json("name: 'neil2', group: null"));
        collection().insertOne(json("name: 'neil3'"));

        // check {group: null} vs {group: {$exists: false}} filter
        assertThat(collection().find(json("group: null")))
            .as("should have two neils (neil2, neil3)")
            .hasSize(2);

        assertThat(collection().find(exists("group", false)))
            .as("should have one neils (neil3)")
            .hasSize(1);

        // same check but for fields which do not exist in DB
        assertThat(collection().find(json("other: null")))
            .as("should return all documents")
            .hasSize(5);

        assertThat(collection().find(exists("other", false)))
            .as("should return all documents")
            .hasSize(5);
    }

    @Test
    void testInWithNullMatchesMissingField() {
        collection().insertMany(List.of(
            json("_id: 1, a: 1"),
            json("_id: 2, a: 2"),
            json("_id: 3, a: 3"),
            json("_id: 4, a: 4"),
            json("_id: 5"))
        );

        Bson inQueryWithNull = in("a", 2, null, 3);
        assertThat(collection().find(inQueryWithNull).projection(json("_id: 1")))
            .containsExactly(
                json("_id: 2"),
                json("_id: 3"),
                json("_id: 5")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/48
    @Test
    void testExistsOnDocumentPaths() {
        collection().insertOne(json("_id: 1, a: {b: 1}"));
        collection().insertOne(json("_id: 2, a: null"));
        collection().insertOne(json("_id: 3, a: {b: null}"));
        collection().insertOne(json("_id: 4"));

        assertThat(collection().find(json("'a.b': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 2, a: null"),
                json("_id: 4")
            );

        assertThat(collection().find(json("'a.b': {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 3, a: {b: null}")
            );

        assertThat(collection().find(json("a: {b: {$exists: true}}"))).isEmpty();

        assertThat(collection().find(json("a: {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 2, a: null"),
                json("_id: 3, a: {b: null}")
            );

        assertThat(collection().find(json("b: {$exists: true}"))).isEmpty();
    }

    @Test
    void testExistsOnArrayIndices() {
        collection().insertOne(json("_id: 1, a: {b: 1}"));
        collection().insertOne(json("_id: 2, a: ['X', 'Y', 'Z']"));
        collection().insertOne(json("_id: 3, a: [[1, 2], [3, 4]]"));
        collection().insertOne(json("_id: 4, a: ['x']"));
        collection().insertOne(json("_id: 5, a: []"));
        collection().insertOne(json("_id: 6, a: null"));
        collection().insertOne(json("_id: 7"));

        assertThat(collection().find(json("'a.1': {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 2, a: ['X', 'Y', 'Z']"),
                json("_id: 3, a: [[1, 2], [3, 4]]")
            );

        assertThat(collection().find(json("'a.0': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 5, a: []"),
                json("_id: 6, a: null"),
                json("_id: 7")
            );

        assertThat(collection().find(json("'a.0.1': {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 3, a: [[1, 2], [3, 4]]")
            );

        assertThat(collection().find(json("'a.0.1': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 2, a: ['X', 'Y', 'Z']"),
                json("_id: 4, a: ['x']"),
                json("_id: 5, a: []"),
                json("_id: 6, a: null"),
                json("_id: 7")
            );
    }

    // https://github.com/bwaldvogel/mongo-java-server/issues/53
    @Test
    void testExistsWithTrailingDot() {
        collection().insertOne(json("_id: 1, a: {b: 1}"));
        collection().insertOne(json("_id: 2, a: ['X', 'Y', 'Z']"));
        collection().insertOne(json("_id: 3, a: [[1, 2], [3, 4]]"));
        collection().insertOne(json("_id: 4, a: ['x']"));
        collection().insertOne(json("_id: 5, a: []"));
        collection().insertOne(json("_id: 6, a: null"));
        collection().insertOne(json("_id: 7"));
        collection().insertOne(json("_id: 8, a: {b: {c: 'd'}}"));

        assertThat(collection().find(json("'a.': {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 2, a: ['X', 'Y', 'Z']"),
                json("_id: 3, a: [[1, 2], [3, 4]]"),
                json("_id: 4, a: ['x']"),
                json("_id: 5, a: []")
            );

        assertThat(collection().find(json("'a.1.': {$exists: true}")))
            .containsExactlyInAnyOrder(
                json("_id: 3, a: [[1, 2], [3, 4]]")
            );

        assertThat(collection().find(json("'.a': {$exists: true}"))).isEmpty();
        assertThat(collection().find(json("'a.b.': {$exists: true}"))).isEmpty();
        assertThat(collection().find(json("'a..': {$exists: true}"))).isEmpty();
        assertThat(collection().find(json("'a.....111': {$exists: true}"))).isEmpty();

        assertThat(collection().find(json("'a.': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 6, a: null"),
                json("_id: 7"),
                json("_id: 8, a: {b: {c: 'd'}}")
            );

        assertThat(collection().find(json("'a.1.': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 2, a: ['X', 'Y', 'Z']"),
                json("_id: 4, a: ['x']"),
                json("_id: 5, a: []"),
                json("_id: 6, a: null"),
                json("_id: 7"),
                json("_id: 8, a: {b: {c: 'd'}}")
            );

        assertThat(collection().find(json("'a..': {$exists: false}")))
            .containsExactlyInAnyOrder(
                json("_id: 1, a: {b: 1}"),
                json("_id: 2, a: ['X', 'Y', 'Z']"),
                json("_id: 3, a: [[1, 2], [3, 4]]"),
                json("_id: 4, a: ['x']"),
                json("_id: 5, a: []"),
                json("_id: 6, a: null"),
                json("_id: 7"),
                json("_id: 8, a: {b: {c: 'd'}}")
            );
    }

}
