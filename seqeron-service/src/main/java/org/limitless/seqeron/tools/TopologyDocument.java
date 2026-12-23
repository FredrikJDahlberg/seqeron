package org.limitless.seqeron.tools;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.SchemaFactory;
import org.limitless.seqeron.protocol.FrameLayer;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.ErrorHandler;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;

/**
 * <p><b>An instance of this class is a valid document.</b> {@link #read} parses and validates in one step,
 * before {@link ClusterCtl} publishes a byte: a file that failed half-way through publishing would leave a
 * gateway list the log has already closed.
 */
public record TopologyDocument(List<GroupRow> groups, List<TopologyRow> gateways, List<ApplicationRow> applications,
                               List<ProtocolRow> protocols, SnapshotPolicy snapshots) {
    /** One group: its {@code groupNames} slot (§7.4). */
    public record GroupRow(String groupName, int groupId) { }

    /** One list row: an elected gateway pair's instance. */
    public record TopologyRow(String gatewayName, int gatewayId, int gatewaySourceId, int preferenceRank, int groupId,
                              boolean snapshot, int maxPayloadLength) { }

    /** One co-located application: the producer kind that is not elected (§5). */
    public record ApplicationRow(String applicationName, int sourceId, int groupId, boolean snapshot,
                                 int maxPayloadLength) { }

    /** The {@code <snapshots>} element; {@code null} in a document without one, which starts no round. */
    public record SnapshotPolicy(long intervalSeconds, long bytes) { }

    /** One protocol-registry row: what a shared payloadId is called in this deployment (§6.3). */
    public record ProtocolRow(int payloadId, int protocolVersion, String protocolName) { }

    private static final String TOPOLOGY_NS = "http://limitless.org/seqeron/topology/1";

    /** {@code clusterctl}'s own {@code sourceId} for the markers it submits; never a deployment's. */
    static final int RESERVED_SOURCE_ID = 2;

    /**
     * Reads {@code file}, validated against the packaged {@code topology.xsd} as it parses and then against
     * the two checks a row cannot make about itself. The SBE schemas its rows name are read too, each path relative to
     * {@code file}.
     * @throws SAXParseException        the document does not satisfy the schema — carries line and column
     * @throws IllegalArgumentException the document is well-formed and schema-valid but not a deployment
     */
    public static TopologyDocument read(final File file)
        throws IOException, SAXException, ParserConfigurationException {
        final Element root = parser().parse(file).getDocumentElement();
        final List<GroupRow> groups = new ArrayList<>();
        final Map<String, Integer> groupIds = new HashMap<>();
        for (final Element row : childElements(root, "groups", "group")) {
            groups.add(new GroupRow(row.getAttribute("name"), Integer.parseInt(row.getAttribute("id"))));
            groupIds.put(row.getAttribute("name"), Integer.parseInt(row.getAttribute("id")));
        }
        groups.sort((a, b) -> Integer.compare(a.groupId(), b.groupId()));
        final List<TopologyRow> gateways = new ArrayList<>();
        for (final Element row : childElements(root, "gateways", "gateway")) {
            gateways.add(new TopologyRow(row.getAttribute("name"), Integer.parseInt(row.getAttribute("id")),
                                         Integer.parseInt(row.getAttribute("sourceId")),
                                         Integer.parseInt(row.getAttribute("rank")),
                                         groupIds.get(row.getAttribute("group")), snapshot(row),
                                         maxPayload(row, file)));
        }
        final List<ApplicationRow> applications = new ArrayList<>();
        for (final Element row : childElements(root, "applications", "application")) {
            applications.add(new ApplicationRow(row.getAttribute("name"),
                                                Integer.parseInt(row.getAttribute("sourceId")),
                                                groupIds.get(row.getAttribute("group")), snapshot(row),
                                                maxPayload(row, file)));
        }
        final List<ProtocolRow> protocols = new ArrayList<>();
        for (final Element row : childElements(root, "protocols", "protocol")) {
            protocols.add(new ProtocolRow(Integer.parseInt(row.getAttribute("payloadId")),
                                          Integer.parseInt(row.getAttribute("version")),
                                          row.getAttribute("name")));
        }
        final NodeList policies = root.getElementsByTagNameNS(TOPOLOGY_NS, "snapshots");
        final SnapshotPolicy snapshots = policies.getLength() == 0 ? null
            : snapshotPolicy((Element)policies.item(0));
        validate(gateways, applications, snapshots);
        return new TopologyDocument(groups, gateways, applications, protocols, snapshots);
    }

    /** The {@code GroupsRegistered.groupNames} this document declares: group {@code g}'s name in slot g − 1. */
    public String[] groupNames() {
        final String[] names = new String[FrameLayer.MAX_GROUPS];
        for (final GroupRow group : groups) {
            names[group.groupId() - 1] = group.groupName();
        }
        return names;
    }

    /** The {@code <snapshots>} element; {@code bytes} is optional, and the DOM does not apply the schema's default. */
    private static SnapshotPolicy snapshotPolicy(final Element element) {
        final String bytes = element.getAttribute("bytes");
        return new SnapshotPolicy(Long.parseLong(element.getAttribute("interval")),
                                  bytes.isEmpty() ? 0 : Long.parseLong(bytes));
    }

    /** A row's {@code snapshot} attribute; {@code xs:boolean} spells true two ways, and absent is false. */
    private static boolean snapshot(final Element row) {
        final String value = row.getAttribute("snapshot");
        return "true".equals(value) || "1".equals(value);
    }

    /**
     * The larger of a row's {@code maxPayload} and what its {@code schemas} need; the protocol's limit if it has
     * neither.
     */
    private static int maxPayload(final Element row, final File file) {
        final String value = row.getAttribute("maxPayload");
        final String schemas = row.getAttribute("schemas").strip();
        if (value.isEmpty() && schemas.isEmpty()) {
            return FrameLayer.MAX_PAYLOAD_LENGTH;
        }
        int limit = value.isEmpty() ? 0 : Integer.parseInt(value);
        if (!schemas.isEmpty()) {
            for (final String schema : schemas.split("\\s+")) {
                limit = Math.max(limit, PayloadLimit.of(file.toPath().resolveSibling(schema).toFile()));
            }
        }
        return limit;
    }

    /**
     * Builds a parser that validates against the packaged {@code topology.xsd} as it reads, ignoring any
     * {@code schemaLocation} the document names (§6.4), with entity resolution disabled.
     */
    private static DocumentBuilder parser() throws IOException, SAXException, ParserConfigurationException {
        final SchemaFactory schemaFactory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
        schemaFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        schemaFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        final DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        try (InputStream xsd = TopologyDocument.class.getResourceAsStream("/topology.xsd")) {
            if (null == xsd) {
                throw new IOException("topology.xsd missing from the clusterctl jar");
            }
            factory.setSchema(schemaFactory.newSchema(new StreamSource(xsd)));
        }
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        factory.setNamespaceAware(true);
        final DocumentBuilder builder = factory.newDocumentBuilder();
        builder.setErrorHandler(new ErrorHandler() {
            @Override
            public void warning(final SAXParseException ex) throws SAXException {
                throw ex;
            }

            @Override
            public void error(final SAXParseException ex) throws SAXException {
                throw ex;
            }

            @Override
            public void fatalError(final SAXParseException ex) throws SAXException {
                throw ex;
            }
        });
        return builder;
    }

    /** The {@code <row>} elements of {@code root}'s {@code <section>}, in document order; empty if absent. */
    private static List<Element> childElements(final Element root, final String section, final String row) {
        final List<Element> elements = new ArrayList<>();
        final NodeList sections = root.getElementsByTagNameNS(TOPOLOGY_NS, section);
        if (sections.getLength() > 0) {
            final NodeList rows = ((Element)sections.item(0)).getElementsByTagNameNS(TOPOLOGY_NS, row);
            for (int i = 0; i < rows.getLength(); i++) {
                final Node node = rows.item(i);
                if (Node.ELEMENT_NODE == node.getNodeType()) {
                    elements.add((Element)node);
                }
            }
        }
        return elements;
    }

    /**
     * The checks the XSD cannot make about rows' relations: exactly one rank-0 per gateway {@code sourceId},
     * no §5-reserved {@code sourceId}, no application {@code sourceId} a gateway row claims — which
     * <b>S-6</b> would otherwise silently refuse frame by frame at run time — one {@code snapshot} value, one
     * group and one {@code maxPayload} per gateway {@code sourceId}, and under {@code <snapshots>} a
     * participating row and no other kind.
     */
    private static void validate(final List<TopologyRow> rows, final List<ApplicationRow> applications,
                                 final SnapshotPolicy snapshots) {
        boolean participating = false;
        boolean excluded = false;
        for (final TopologyRow row : rows) {
            if (RESERVED_SOURCE_ID == row.gatewaySourceId()) {
                throw new IllegalArgumentException(row.gatewayName() + ": sourceId " + RESERVED_SOURCE_ID +
                                                   " is reserved for clusterctl's own markers");
            }
            int primaries = 0;
            for (final TopologyRow other : rows) {
                if (other.gatewaySourceId() == row.gatewaySourceId() && other.preferenceRank() == 0) {
                    primaries++;
                }
            }
            if (primaries != 1) {
                throw new IllegalArgumentException("sourceId " + row.gatewaySourceId() + " has " + primaries +
                                                   " rank-0 row(s), needs exactly 1");
            }
            for (final TopologyRow other : rows) {
                if (other.gatewaySourceId() == row.gatewaySourceId() && other.snapshot() != row.snapshot()) {
                    throw new IllegalArgumentException("sourceId " + row.gatewaySourceId() + ": " +
                                                       row.gatewayName() + " and " + other.gatewayName() +
                                                       " disagree on snapshot");
                }
                if (other.gatewaySourceId() == row.gatewaySourceId() && other.groupId() != row.groupId()) {
                    throw new IllegalArgumentException("sourceId " + row.gatewaySourceId() + ": " + row.gatewayName() +
                                                       " and " + other.gatewayName() + " disagree on group");
                }
                if (other.gatewaySourceId() == row.gatewaySourceId() &&
                    other.maxPayloadLength() != row.maxPayloadLength()) {
                    throw new IllegalArgumentException("sourceId " + row.gatewaySourceId() + ": " + row.gatewayName() +
                                                       " and " + other.gatewayName() + " disagree on maxPayload");
                }
            }
            participating |= row.snapshot();
            excluded |= !row.snapshot();
        }
        for (final ApplicationRow application : applications) {
            if (RESERVED_SOURCE_ID == application.sourceId()) {
                throw new IllegalArgumentException(application.applicationName() + ": sourceId " +
                                                   RESERVED_SOURCE_ID + " is reserved for clusterctl's own markers");
            }
            for (final TopologyRow row : rows) {
                if (row.gatewaySourceId() == application.sourceId()) {
                    throw new IllegalArgumentException(application.applicationName() + ": sourceId " +
                                                       application.sourceId() + " is gateway " +
                                                       row.gatewayName() + "'s");
                }
            }
            participating |= application.snapshot();
            excluded |= !application.snapshot();
        }
        if (snapshots != null && !participating) {
            throw new IllegalArgumentException("<snapshots> with no row marked snapshot=\"true\" starts rounds "
                                               + "no source takes part in");
        }
        if (snapshots != null && excluded) {
            throw new IllegalArgumentException("<snapshots> needs snapshot=\"true\" on every row: a restart "
                                               + "discards the queue below the cut");
        }
    }
}
