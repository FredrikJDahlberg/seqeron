package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The limit a schema gives its topology row. Too low and a client's longest message is refused for good, so the sizes
 * are pinned at their edges: each message below is its 8-byte header and a body counted out beside it.
 */
class PayloadLimitTest {
    @TempDir private Path dir;

    @Test
    @DisplayName("a fixed message takes its block and the messageHeader")
    void fixedMessage() throws Exception {
        assertEquals(256, limit(message("<field name=\"a\" id=\"1\" type=\"Text248\"/>"))); // 8 + 248
        assertEquals(512, limit(message("""
                <field name="a" id="1" type="Text248"/><field name="b" id="2" type="uint8"/>"""))); // 8 + 249
    }

    @Test
    @DisplayName("the longest message counts, wherever it stands")
    void longestMessage() throws Exception {
        final String small = """
                <sbe:message name="S" id="2"><field name="a" id="1" type="uint8"/></sbe:message>""";
        final String large = message("<field name=\"a\" id=\"1\" type=\"Text300\"/>");
        assertEquals(512, limit(small + large));
        assertEquals(512, limit(large + small));
    }

    @Test
    @DisplayName("a group takes its header and its most entries")
    void group() throws Exception {
        // 8 + 4 + 10 * 24 = 252, and 4 bytes more fill the size exactly
        final String ten = """
                <group name="g" id="1" dimensionType="UpTo10"><field name="a" id="2" type="Text24"/></group>""";
        assertEquals(256, limit(message("<field name=\"f\" id=\"3\" type=\"uint32\"/>" + ten)));
        assertEquals(512, limit(message("<field name=\"f\" id=\"3\" type=\"uint64\"/>" + ten)));
    }

    @Test
    @DisplayName("a variable-length field takes its length prefix and its maxValue")
    void variableLengthField() throws Exception {
        // 8 + 24 + 20 + 2 + 200 = 254, and with 24 bytes for the 20, 258
        final String text = "<field name=\"a\" id=\"1\" type=\"Text24\"/>";
        final String data = "<data name=\"d\" id=\"9\" type=\"UpTo200\"/>";
        assertEquals(256, limit(message(text + "<field name=\"b\" id=\"2\" type=\"Text20\"/>" + data)));
        assertEquals(512, limit(message(text + "<field name=\"b\" id=\"2\" type=\"Text24\"/>" + data)));
    }

    @Test
    @DisplayName("nested groups and their fields multiply")
    void nestedGroups() throws Exception {
        // inner 4 + 10 * (24 + 2 + 200) = 2264, so 8 + 4 + 2 * (1 + 2264) = 4542
        assertEquals(8874, limit(message("""
                <group name="outer" id="1" dimensionType="UpTo2"><field name="a" id="2" type="uint8"/>
                  <group name="inner" id="3" dimensionType="UpTo10"><field name="b" id="4" type="Text24"/>
                    <data name="d" id="5" type="UpTo200"/></group></group>""")));
        // one outer entry fewer would fit 4096, as the inner group alone does
        assertEquals(4096, limit(message("""
                <group name="inner" id="3" dimensionType="UpTo10"><field name="b" id="4" type="Text24"/>
                  <data name="d" id="5" type="UpTo200"/></group>""")));
    }

    @Test
    @DisplayName("two groups in a row both count")
    void siblingGroups() throws Exception {
        // 8 + 2 * (4 + 240) = 496, then 16 bytes more is 512
        final String groups = """
                <group name="g" id="1" dimensionType="UpTo10"><field name="a" id="2" type="Text24"/></group>
                <group name="h" id="3" dimensionType="UpTo10"><field name="a" id="4" type="Text24"/></group>""";
        assertEquals(512,
                     limit(message("<field name=\"x\" id=\"5\" type=\"uint64\"/><field name=\"y\" id=\"6\" "
                                   + "type=\"uint64\"/>" + groups)));
        assertEquals(1024, limit(message("<field name=\"x\" id=\"5\" type=\"Text24\"/>" + groups)));
    }

    @Test
    @DisplayName("an unbounded group or field is refused by name")
    void unboundedIsRefused() {
        refused(message("<data name=\"note\" id=\"1\" type=\"Unbounded\"/>"), "M.note may hold 65534 bytes");
        refused(message("<data name=\"note\" id=\"1\" type=\"UpTo100000\"/>"), "M.note may hold 100000 bytes");
        refused(message("""
                <group name="legs" id="1" dimensionType="groupSizeEncoding"><field name="a" id="2" type="uint32"/>
                </group>"""), "M.legs may hold 65534 entries of 4 bytes");
    }

    @Test
    @DisplayName("a message whose bounded parts add up to more than a frame carries is refused")
    void tooLongIsRefused() {
        final StringBuilder fields = new StringBuilder();
        for (int i = 1; i <= 30; i++) {
            fields.append("<field name=\"f").append(i).append("\" id=\"").append(i).append("\" type=\"Text300\"/>");
        }
        refused(message(fields.toString()), "M may take 9008 bytes");
    }

    @Test
    @DisplayName("a file that is no SBE schema is refused by name")
    void invalidSchemaIsRefused() {
        refused(message("<field name=\"a\" id=\"1\" type=\"NoSuchType\"/>"), "NoSuchType");
        refused("", "schema.xml");
    }

    private static String message(final String body) {
        return "<sbe:message name=\"M\" id=\"1\">" + body + "</sbe:message>";
    }

    /** A schema with {@code messages}, and types whose maximums the tests count with. */
    static String schema(final String messages) {
        return """
                <?xml version="1.0" encoding="UTF-8"?>
                <sbe:messageSchema xmlns:sbe="http://fixprotocol.io/2016/sbe" package="test" id="1" version="0"
                                   byteOrder="littleEndian">
                  <types>
                    <composite name="messageHeader">
                      <type name="blockLength" primitiveType="uint16"/><type name="templateId" primitiveType="uint16"/>
                      <type name="schemaId" primitiveType="uint16"/><type name="version" primitiveType="uint16"/>
                    </composite>
                    <composite name="groupSizeEncoding">
                      <type name="blockLength" primitiveType="uint16"/><type name="numInGroup" primitiveType="uint16"/>
                    </composite>
                    <composite name="UpTo2">
                      <type name="blockLength" primitiveType="uint16"/>
                      <type name="numInGroup" primitiveType="uint16" maxValue="2"/>
                    </composite>
                    <composite name="UpTo10">
                      <type name="blockLength" primitiveType="uint16"/>
                      <type name="numInGroup" primitiveType="uint16" maxValue="10"/>
                    </composite>
                    <composite name="UpTo200">
                      <type name="length" primitiveType="uint16" maxValue="200"/>
                      <type name="varData" primitiveType="uint8" length="0"/>
                    </composite>
                    <composite name="Unbounded">
                      <type name="length" primitiveType="uint16"/><type name="varData" primitiveType="uint8" length="0"/>
                    </composite>
                    <composite name="UpTo100000">
                      <type name="length" primitiveType="uint32" maxValue="100000"/>
                      <type name="varData" primitiveType="uint8" length="0"/>
                    </composite>
                    <type name="Text20" primitiveType="char" length="20"/>
                    <type name="Text24" primitiveType="char" length="24"/>
                    <type name="Text248" primitiveType="char" length="248"/>
                    <type name="Text300" primitiveType="char" length="300"/>
                  </types>
                """ + messages + "</sbe:messageSchema>\n";
    }

    private int limit(final String messages) throws Exception {
        final Path file = dir.resolve("schema.xml");
        Files.writeString(file, schema(messages));
        return PayloadLimit.of(file.toFile());
    }

    private void refused(final String messages, final String reason) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> limit(messages));
        assertTrue(ex.getMessage().contains(reason), ex.getMessage());
    }
}
