package io.pageview.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class PageviewParserTest {

    private static PageviewParser.Result parse(String s) {
        return PageviewParser.parse(s.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void parsesTheBriefSample() {
        var r = parse("{\"user_id\":1234,\"postcode\":\"SW19\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":1611662684}");
        assertThat(r.valid()).isTrue();
        assertThat(r.pageview()).isEqualTo(new Pageview(1234, "SW19", "www.website.com/index.html", 1611662684));
        assertThat(r.pageview().timestampMillis()).isEqualTo(1611662684000L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not json", "{\"user_id\":1", "[1,2]", "{} {}",
            "{'user_id': 1234, 'postcode': 'SW19', 'webpage': 'x', 'timestamp': 1611662684}"})
    void rejectsMalformedJson(String value) {
        assertThat(parse(value).rejection()).isEqualTo(PageviewParser.Rejection.MALFORMED_JSON);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":1611662684}",
            "{\"user_id\":\"1234\",\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":1611662684}",
            "{\"user_id\":1234,\"postcode\":\"\",\"webpage\":\"x\",\"timestamp\":1611662684}",
            "{\"user_id\":1234,\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":1611662684.5}",
            "{\"user_id\":1234,\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":1611662684000}",
            "{\"user_id\":1234,\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":-1}",
            "{\"user_id\":1234,\"postcode\":7,\"webpage\":\"x\",\"timestamp\":1611662684}"})
    void rejectsInvalidFields(String value) {
        assertThat(parse(value).rejection()).isEqualTo(PageviewParser.Rejection.INVALID_FIELDS);
    }

    @Test
    void rejectsDuplicateFieldNames() {
        var r = parse("{\"user_id\":1,\"postcode\":\"SW19\",\"postcode\":\"EC2\",\"webpage\":\"x\",\"timestamp\":1611662684}");
        assertThat(r.valid()).isFalse();
    }
}
