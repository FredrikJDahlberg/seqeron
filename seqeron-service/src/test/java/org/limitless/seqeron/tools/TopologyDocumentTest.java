package org.limitless.seqeron.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.limitless.seqeron.protocol.FrameLayer;
import org.limitless.seqeron.tools.TopologyDocument.GroupRow;
import org.xml.sax.SAXParseException;

/**
 * What {@code clusterctl load-topology} accepts and what it refuses. Every case here is one an operator only
 * ever meets as a refusal, which is exactly why they are worth pinning: a check that silently stopped
 * applying would look, from the outside, like a document that was fine — and the deployment would come up
 * with no primary gateway, or with an application whose traffic is dropped frame by frame at run time.
 *
 * <p>The two layers are asserted separately because they fail differently and an operator reads them
 * differently: {@link SAXParseException} carries the line and column of the offending row, while the
 * relational checks {@link TopologyDocument} makes itself name the rows in conflict.
 */
class TopologyDocumentTest {
    @TempDir
    private Path dir;

    /** One group, which every row below names. */
    private static final String ORDERS = "<group name=\"orders\" id=\"1\"/>";

    /** A well-formed pair — two instances of one logical gateway, sharing a sourceId, one of them rank 0. */
    private static final String GATEWAY_PAIR = """
            <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0"/>
            <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1"/>""";

    // ── accepted ──────────────────────────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("all three sections are read in document order")
    void readsAllThreeSections() throws Exception {
        final TopologyDocument topology = read(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="8"/>
                <application name="basicdata" group="orders" sourceId="5"/>""", """
                <protocol payloadId="2" version="1" name="order"/>
                <protocol payloadId="3" version="1" name="session"/>"""));

        assertEquals(2, topology.gateways().size());
        assertEquals("GW-A", topology.gateways().get(0).gatewayName(), "document order is publish order");
        assertEquals(9, topology.gateways().get(1).gatewaySourceId(), "a pair shares one sourceId");
        assertEquals(1, topology.gateways().get(1).preferenceRank());
        assertEquals("basicdata", topology.applications().get(1).applicationName());
        assertEquals(3, topology.protocols().get(1).payloadId());
    }

    @Test
    @DisplayName("the groups are read in ascending groupId, and each row carries the groupId its group names")
    void readsTheGroups() throws Exception {
        final TopologyDocument topology = read(document("""
                <group name="risk" id="3"/>
                <group name="orders" id="1"/>""", GATEWAY_PAIR, """
                <application name="hedger" group="risk" sourceId="5"/>""", null, null));

        assertEquals(List.of(new GroupRow("orders", 1), new GroupRow("risk", 3)), topology.groups());
        assertEquals(1, topology.gateways().get(1).groupId());
        assertEquals(3, topology.applications().get(0).groupId());
        assertEquals("orders", topology.groupNames()[0]);
        assertNull(topology.groupNames()[1], "an undeclared slot is empty");
        assertEquals("risk", topology.groupNames()[2]);
    }

    @Test
    @DisplayName("a document may declare no gateways: a later load may add only applications")
    void gatewaysMayBeAbsentOrEmpty() throws Exception {
        assertTrue(read(document(ORDERS, null, """
                <application name="probe" group="orders" sourceId="8"/>""", null, null)).gateways().isEmpty());
        assertTrue(read(document("", null, null)).gateways().isEmpty());
    }

    @Test
    @DisplayName("a deployment with no applications and no protocols declares neither section")
    void applicationsAndProtocolsMayBeAbsent() throws Exception {
        final TopologyDocument topology = read(document(GATEWAY_PAIR, null, null));

        assertEquals(2, topology.gateways().size());
        assertTrue(topology.applications().isEmpty());
        assertTrue(topology.protocols().isEmpty());
    }

    @Test
    @DisplayName("snapshot participation and the snapshot policy are read; both default to off")
    void readsSnapshotSettings() throws Exception {
        final TopologyDocument off = read(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="8"/>""", null));
        assertFalse(off.gateways().get(0).snapshot());
        assertFalse(off.applications().get(0).snapshot());
        assertNull(off.snapshots(), "no <snapshots>, no rounds");

        final TopologyDocument on = read(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" snapshot="true"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1" snapshot="1"/>""", """
                <application name="probe" group="orders" sourceId="8" snapshot="true"/>""", null, "<snapshots interval=\"3600\"/>"));
        assertTrue(on.gateways().get(1).snapshot(), "xs:boolean spells true as 1 too");
        assertTrue(on.applications().get(0).snapshot());
        assertEquals(3600, on.snapshots().intervalSeconds());
        assertEquals(0, on.snapshots().bytes(), "no bytes, no byte trigger");
    }

    @Test
    @DisplayName("the snapshot policy's bytes are read as the full 64 bits")
    void readsSnapshotBytes() throws Exception {
        final TopologyDocument topology = read(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" snapshot="true"/>""", null, null,
                "<snapshots interval=\"0\" bytes=\"9223372036854775807\"/>"));
        assertEquals(Long.MAX_VALUE, topology.snapshots().bytes());
    }

    @Test
    @DisplayName("the two optional sections may be present and empty")
    void applicationsAndProtocolsMayBeEmpty() throws Exception {
        final TopologyDocument topology = read(document(GATEWAY_PAIR, "", ""));

        assertTrue(topology.applications().isEmpty());
        assertTrue(topology.protocols().isEmpty());
    }

    @Test
    @DisplayName("maxPayload is read per row and defaults to the protocol's limit")
    void readsMaxPayload() throws Exception {
        final TopologyDocument topology = read(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" maxPayload="512"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1" maxPayload="512"/>""", """
                <application name="probe" group="orders" sourceId="8" maxPayload="1"/>
                <application name="other" group="orders" sourceId="7"/>""", null));
        assertEquals(512, topology.gateways().get(1).maxPayloadLength());
        assertEquals(1, topology.applications().get(0).maxPayloadLength());
        assertEquals(FrameLayer.MAX_PAYLOAD_LENGTH, topology.applications().get(1).maxPayloadLength());
    }

    // ── refused by topology.xsd ───────────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("payloadId 1 is never registrable — the schema is C-1's only enforcement")
    void retiredPayloadIdIsRefused() {
        refusedBySchema(document(GATEWAY_PAIR, null, """
                <protocol payloadId="1" version="1" name="core"/>"""));
    }

    @Test
    @DisplayName("payloadId 0 is invalid on the wire and refused with it")
    void payloadIdZeroIsRefused() {
        refusedBySchema(document(GATEWAY_PAIR, null, """
                <protocol payloadId="0" version="1" name="nothing"/>"""));
    }

    @Test
    @DisplayName("a document with no group is refused — a log with no group has no queue")
    void noGroupIsRefused() {
        refusedBySchema(document(null, GATEWAY_PAIR, null, null, null));
        refusedBySchema(document("", GATEWAY_PAIR, null, null, null));
    }

    @Test
    @DisplayName("schemas gives a row the size its longest message needs, read beside the document")
    void readsSchemas() throws Exception {
        Files.writeString(dir.resolve("orders.xml"), PayloadLimitTest.schema("""
                <sbe:message name="Order" id="1"><field name="a" id="1" type="Text300"/></sbe:message>"""));
        Files.writeString(dir.resolve("ticks.xml"), PayloadLimitTest.schema("""
                <sbe:message name="Tick" id="1"><field name="a" id="1" type="uint64"/></sbe:message>"""));
        final List<TopologyDocument.ApplicationRow> rows = read(document(null, """
                <application name="a" group="orders" sourceId="8" schemas="orders.xml"/>
                <application name="b" group="orders" sourceId="9" schemas="ticks.xml orders.xml"/>
                <application name="c" group="orders" sourceId="10" schemas="ticks.xml"/>
                <application name="d" group="orders" sourceId="11" schemas="ticks.xml" maxPayload="700"/>
                <application name="e" group="orders" sourceId="12" schemas="orders.xml" maxPayload="9"/>""", null))
            .applications();
        assertEquals(List.of(512, 512, 256, 700, 512),
                     rows.stream().map(TopologyDocument.ApplicationRow::maxPayloadLength).toList());
    }

    @Test
    @DisplayName("a schemas attribute naming no file, or a missing one, is refused")
    void schemasWithoutAFileAreRefused() {
        refusedBySchema(document(null, """
                <application name="probe" group="orders" sourceId="8" schemas=" "/>""", null));
        assertRefused(document(null, """
                <application name="probe" group="orders" sourceId="8" schemas="absent.xml"/>""", null), "absent.xml");
    }

    @Test
    @DisplayName("a maxPayload no frame can carry, or none at all, is refused")
    void maxPayloadOutOfRangeIsRefused() {
        refusedBySchema(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="8" maxPayload="0"/>""", null));
        refusedBySchema(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="8" maxPayload="8875"/>""", null));
    }

    @Test
    @DisplayName("a groupId outside 1..16 has no groupMask bit")
    void groupIdOutOfRangeIsRefused() {
        refusedBySchema(document("<group name=\"orders\" id=\"0\"/>", GATEWAY_PAIR, null, null, null));
        refusedBySchema(document("<group name=\"orders\" id=\"17\"/>", GATEWAY_PAIR, null, null, null));
    }

    @Test
    @DisplayName("a group's name fills at most its 32-byte groupNames slot")
    void groupNameLongerThanItsSlotIsRefused() throws Exception {
        final String full = "g".repeat(32);
        assertEquals(
            full, read(document("<group name=\"" + full + "\" id=\"16\"/>", null, null, null, null)).groupNames()[15]);
        refusedBySchema(document("<group name=\""
                                     + "g".repeat(33) + "\" id=\"16\"/>",
                                 null, null, null, null));
    }

    @Test
    @DisplayName("two groups may not share an id or a name")
    void duplicateGroupIsRefused() {
        refusedBySchema(document("""
                <group name="orders" id="1"/>
                <group name="risk" id="1"/>""", GATEWAY_PAIR, null, null, null));
        refusedBySchema(document("""
                <group name="orders" id="1"/>
                <group name="orders" id="2"/>""", GATEWAY_PAIR, null, null, null));
    }

    @Test
    @DisplayName("a row must name a group, and a declared one")
    void rowWithoutADeclaredGroupIsRefused() {
        refusedBySchema(document("""
                <gateway name="GW-A" id="1" sourceId="9" rank="0"/>""", null, null));
        refusedBySchema(document("""
                <gateway name="GW-A" group="risk" id="1" sourceId="9" rank="0"/>""", null, null));
        refusedBySchema(document(GATEWAY_PAIR, """
                <application name="probe" group="risk" sourceId="8"/>""", null));
    }

    @Test
    @DisplayName("a duplicate gatewayId is refused — it would silently drop an instance")
    void duplicateGatewayIdIsRefused() {
        refusedBySchema(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0"/>
                <gateway name="GW-B" group="orders" id="1" sourceId="9" rank="1"/>""", null, null));
    }

    @Test
    @DisplayName("a duplicate gateway name is refused — the name is the launch-time join key")
    void duplicateGatewayNameIsRefused() {
        refusedBySchema(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0"/>
                <gateway name="GW-A" group="orders" id="2" sourceId="9" rank="1"/>""", null, null));
    }

    @Test
    @DisplayName("a duplicate payloadId is an operator slip, not a supersede")
    void duplicatePayloadIdIsRefused() {
        refusedBySchema(document(GATEWAY_PAIR, null, """
                <protocol payloadId="2" version="1" name="order"/>
                <protocol payloadId="2" version="2" name="order-v2"/>"""));
    }

    @Test
    @DisplayName("two applications may not share a sourceId")
    void duplicateApplicationSourceIdIsRefused() {
        refusedBySchema(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="8"/>
                <application name="other" group="orders" sourceId="8"/>""", null));
    }

    @Test
    @DisplayName("a name longer than the char[32] it encodes into is refused")
    void oversizedNameIsRefused() {
        refusedBySchema(document("""
                <gateway name="%s" group="orders" id="1" sourceId="9" rank="0"/>""".formatted("G".repeat(33)), null, null));
    }

    @Test
    @DisplayName("a name outside printable US-ASCII is refused")
    void nonAsciiNameIsRefused() {
        refusedBySchema(document("""
                <gateway name="GW-é" group="orders" id="1" sourceId="9" rank="0"/>""", null, null));
    }

    @Test
    @DisplayName("a negative sourceId is refused — -1 is the cluster's own")
    void negativeSourceIdIsRefused() {
        refusedBySchema(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="-1" rank="0"/>""", null, null));
    }

    @Test
    @DisplayName("the sections must appear in publish order")
    void sectionsOutOfOrderAreRefused() {
        refusedBySchema("""
                <?xml version="1.0" encoding="UTF-8"?>
                <topology xmlns="http://limitless.org/seqeron/topology/1">
                  <groups>%s</groups>
                  <protocols><protocol payloadId="2" version="1" name="order"/></protocols>
                  <gateways>%s</gateways>
                </topology>
                """.formatted(ORDERS, GATEWAY_PAIR));
    }

    @Test
    @DisplayName("a document in another namespace is not a topology document")
    void wrongNamespaceIsRefused() {
        refusedBySchema("""
                <?xml version="1.0" encoding="UTF-8"?>
                <topology xmlns="http://example.org/topology">
                  <groups>%s</groups>
                  <gateways>%s</gateways>
                </topology>
                """.formatted(ORDERS, GATEWAY_PAIR));
    }

    @Test
    @DisplayName("a DOCTYPE is refused outright rather than resolved")
    void doctypeIsRefused() {
        refusedBySchema("""
                <?xml version="1.0" encoding="UTF-8"?>
                <!DOCTYPE topology [<!ENTITY x "y">]>
                <topology xmlns="http://limitless.org/seqeron/topology/1">
                  <groups>%s</groups>
                  <gateways>%s</gateways>
                </topology>
                """.formatted(ORDERS, GATEWAY_PAIR));
    }

    @Test
    @DisplayName("a schemaLocation the document names is ignored — the packaged schema is the one that binds")
    void documentSuppliedSchemaLocationIsIgnored() {
        // A file that may name its own schema may name a lax one, which would make C-1 advisory.
        refusedBySchema("""
                <?xml version="1.0" encoding="UTF-8"?>
                <topology xmlns="http://limitless.org/seqeron/topology/1"
                          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                          xsi:schemaLocation="http://limitless.org/seqeron/topology/1 lax.xsd">
                  <groups>%s</groups>
                  <gateways>%s</gateways>
                  <protocols><protocol payloadId="1" version="1" name="core"/></protocols>
                </topology>
                """.formatted(ORDERS, GATEWAY_PAIR));
    }

    @Test
    @DisplayName("<snapshots> needs an interval, and a non-negative one")
    void snapshotsWithoutAValidIntervalAreRefused() {
        refusedBySchema(document(GATEWAY_PAIR, null, null, "<snapshots/>"));
        refusedBySchema(document(GATEWAY_PAIR, null, null, "<snapshots interval=\"-1\"/>"));
    }

    @Test
    @DisplayName("<snapshots> bytes is an int64 and not negative")
    void snapshotsWithoutAValidBytesAreRefused() {
        refusedBySchema(document(GATEWAY_PAIR, null, null, "<snapshots interval=\"0\" bytes=\"-1\"/>"));
        refusedBySchema(document(GATEWAY_PAIR, null, null,
                                 "<snapshots interval=\"0\" bytes=\"9223372036854775808\"/>"));
        refusedBySchema(document(GATEWAY_PAIR, null, null, "<snapshots interval=\"0\" bytes=\"1G\"/>"));
    }

    // ── refused by the loader: the checks a row cannot make about itself ──────────────────────────────

    @Test
    @DisplayName("a logical gateway with no rank-0 row has no primary")
    void noPrimaryIsRefused() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="1"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="2"/>""", null, null), "has 0 rank-0 row(s)");
    }

    @Test
    @DisplayName("a logical gateway with two rank-0 rows has an arbitrary primary")
    void twoPrimariesAreRefused() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="0"/>""", null, null), "has 2 rank-0 row(s)");
    }

    @Test
    @DisplayName("a gateway may not take clusterctl's own sourceId")
    void reservedSourceIdIsRefusedForAGateway() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="2" rank="0"/>""", null, null), "is reserved for clusterctl's own markers");
    }

    @Test
    @DisplayName("an application may not take clusterctl's own sourceId either")
    void reservedSourceIdIsRefusedForAnApplication() {
        assertRefused(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="2"/>""", null), "is reserved for clusterctl's own markers");
    }

    @Test
    @DisplayName("an application sharing a listed gateway's sourceId would be dropped frame by frame")
    void applicationSourceIdCollidingWithAGatewayIsRefused() {
        assertRefused(document(GATEWAY_PAIR, """
                <application name="probe" group="orders" sourceId="9"/>""", null), "is gateway GW-A's");
    }

    @Test
    @DisplayName("the instances of one logical gateway either all take part in snapshots or none does")
    void gatewayPairDisagreeingOnSnapshotIsRefused() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" snapshot="true"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1"/>""", null, null), "disagree on snapshot");
    }

    @Test
    @DisplayName("a standby takes the payloads its primary does")
    void gatewayPairDisagreeingOnMaxPayloadIsRefused() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" maxPayload="512"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1"/>""", null, null), "disagree on maxPayload");
    }

    @Test
    @DisplayName("the instances of one logical gateway read one queue")
    void gatewayPairDisagreeingOnGroupIsRefused() {
        assertRefused(document("""
                <group name="orders" id="1"/>
                <group name="risk" id="2"/>""", """
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0"/>
                <gateway name="GW-B" group="risk" id="2" sourceId="9" rank="1"/>""", null, null, null), "disagree on group");
    }

    @Test
    @DisplayName("<snapshots> with no participating row would start rounds nobody takes part in")
    void snapshotsWithNoParticipantIsRefused() {
        assertRefused(document(GATEWAY_PAIR, null, null, "<snapshots interval=\"60\"/>"),
                      "no row marked snapshot");
    }

    @Test
    @DisplayName("<snapshots> needs every row to take part: a restart discards the queue below the cut")
    void snapshotsWithANonParticipantIsRefused() {
        assertRefused(document("""
                <gateway name="GW-A" group="orders" id="1" sourceId="9" rank="0" snapshot="true"/>
                <gateway name="GW-B" group="orders" id="2" sourceId="9" rank="1" snapshot="true"/>""", """
                <application name="probe" group="orders" sourceId="8"/>""", null, "<snapshots interval=\"60\"/>"),
                      "every row");
    }

    // ── helpers ───────────────────────────────────────────────────────────────────────────────────────

    /** A document with {@link #ORDERS} and the given section bodies; a null section is omitted entirely. */
    private static String document(final String gateways, final String applications, final String protocols) {
        return document(ORDERS, gateways, applications, protocols, null);
    }

    /** The same, followed by {@code snapshots}, the whole element, when it is not null. */
    private static String document(final String gateways, final String applications, final String protocols,
                                   final String snapshots) {
        return document(ORDERS, gateways, applications, protocols, snapshots);
    }

    /** A document with the given section bodies, the groups' among them. */
    private static String document(final String groups, final String gateways, final String applications,
                                   final String protocols, final String snapshots) {
        final StringBuilder xml = new StringBuilder("""
                <?xml version="1.0" encoding="UTF-8"?>
                <topology xmlns="http://limitless.org/seqeron/topology/1">
                """);
        if (groups != null) {
            xml.append("  <groups>").append(groups).append("</groups>\n");
        }
        if (gateways != null) {
            xml.append("  <gateways>").append(gateways).append("</gateways>\n");
        }
        if (applications != null) {
            xml.append("  <applications>").append(applications).append("</applications>\n");
        }
        if (protocols != null) {
            xml.append("  <protocols>").append(protocols).append("</protocols>\n");
        }
        if (snapshots != null) {
            xml.append("  ").append(snapshots).append('\n');
        }
        return xml.append("</topology>\n").toString();
    }

    private TopologyDocument read(final String xml) throws Exception {
        final Path file = Files.createTempFile(dir, "topology", ".xml");
        Files.writeString(file, xml);
        return TopologyDocument.read(file.toFile());
    }

    /** The schema layer refuses, with the line and column an operator needs to find the row. */
    private void refusedBySchema(final String xml) {
        final SAXParseException ex = assertThrows(SAXParseException.class, () -> read(xml));
        assertTrue(ex.getLineNumber() > 0, "an operator has to be able to find the offending row");
    }

    /** The loader's own relational checks refuse, naming the rows in conflict. */
    private void assertRefused(final String xml, final String expected) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> read(xml));
        assertTrue(ex.getMessage().contains(expected),
                   "expected a message naming " + expected + ", got: " + ex.getMessage());
    }
}
