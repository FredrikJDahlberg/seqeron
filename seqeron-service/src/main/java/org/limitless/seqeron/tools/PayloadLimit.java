package org.limitless.seqeron.tools;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.limitless.seqeron.protocol.FrameLayer;
import org.xml.sax.InputSource;
import uk.co.real_logic.sbe.ir.Ir;
import uk.co.real_logic.sbe.ir.Signal;
import uk.co.real_logic.sbe.ir.Token;
import uk.co.real_logic.sbe.xml.IrGenerator;
import uk.co.real_logic.sbe.xml.ParserOptions;
import uk.co.real_logic.sbe.xml.XmlSchemaParser;

/**
 * A topology row's {@code maxPayloadLength} from the SBE schemas its {@code schemas} attribute names (§6.4): the
 * longest message any of them allows, its {@code messageHeader} included, rounded up to a {@link #SIZES size}.
 */
final class PayloadLimit {
    /** The limits a calculation gives, so that a schema may grow a little without changing the topology. */
    private static final int[] SIZES = { 256, 512, 1024, 2048, 4096, FrameLayer.MAX_PAYLOAD_LENGTH };

    private PayloadLimit() {
    }

    /**
     * @param schema an SBE schema file
     * @return the limit its longest message needs, one of {@link #SIZES}
     * @throws IllegalArgumentException if the file is no valid schema, or allows a message no frame can carry
     */
    static int of(final File schema) {
        final Ir ir = parse(schema);
        final int headerLength = ir.headerStructure().tokens().get(0).encodedLength();
        long longest = 0;
        for (final List<Token> message : ir.messages()) {
            final Token begin = message.get(0);
            final long length = headerLength + begin.encodedLength() +
                new Walk(schema, begin.name(), message).variableLength(Signal.END_MESSAGE);
            check(length, schema, begin.name());
            longest = Math.max(longest, length);
        }
        if (longest == 0) {
            throw new IllegalArgumentException(schema + ": no messages");
        }
        for (final int size : SIZES) {
            if (longest <= size) {
                return size;
            }
        }
        throw new AssertionError(longest);
    }

    private static Ir parse(final File schema) {
        final ByteArrayOutputStream errors = new ByteArrayOutputStream();
        final ParserOptions options = ParserOptions.builder()
                                          .stopOnError(true)
                                          .xIncludeAware(true)
                                          .errorPrintStream(new PrintStream(errors, true, StandardCharsets.UTF_8))
                                          .build();
        try {
            // A system id rather than a stream, so that an xi:include resolves beside the schema.
            return new IrGenerator().generate(
                XmlSchemaParser.parse(new InputSource(schema.toURI().toString()), options));
        } catch (final Exception ex) {
            final String detail = errors.toString(StandardCharsets.UTF_8).strip();
            throw new IllegalArgumentException(schema + ": " + (detail.isEmpty() ? ex.getMessage() : detail), ex);
        }
    }

    private static void check(final long length, final File schema, final String name) {
        if (length > FrameLayer.MAX_PAYLOAD_LENGTH) {
            throw new IllegalArgumentException(schema + ": " + name + " may take " + length + " bytes, above " +
                                               FrameLayer.MAX_PAYLOAD_LENGTH);
        }
    }

    /** One message's tokens, walked once. */
    private static final class Walk {
        private final File schema;
        private final String message;
        private final List<Token> tokens;
        private int index = 1;

        Walk(final File schema, final String message, final List<Token> tokens) {
            this.schema = schema;
            this.message = message;
            this.tokens = tokens;
        }

        /** The most bytes the groups and variable-length fields take from here to {@code end}, which it passes. */
        long variableLength(final Signal end) {
            long length = 0;
            while (tokens.get(index).signal() != end) {
                final Token token = tokens.get(index++);
                if (token.signal() == Signal.BEGIN_GROUP) {
                    final String name = message + "." + token.name();
                    final int headerLength = tokens.get(index).encodedLength();
                    final long count = maxValue(typeNamed("numInGroup", name));
                    final long entry = token.encodedLength() + variableLength(Signal.END_GROUP);
                    length += headerLength + bounded(count, entry, name, "numInGroup");
                } else if (token.signal() == Signal.BEGIN_VAR_DATA) {
                    final String name = message + "." + token.name();
                    // The composite's own length is unusable: its varData makes it variable.
                    final Token prefix = typeNamed("length", name);
                    length += prefix.encodedLength() + bounded(maxValue(prefix), 1, name, "length");
                    skipTo(Signal.END_VAR_DATA);
                }
            }
            index++;
            return length;
        }

        private static long maxValue(final Token type) {
            return type.encoding().applicableMaxValue().longValue();
        }

        /** The type called {@code type} in the composite that starts here. */
        private Token typeNamed(final String type, final String name) {
            for (int i = index; tokens.get(i).signal() != Signal.END_COMPOSITE; i++) {
                if (type.equals(tokens.get(i).name())) {
                    return tokens.get(i);
                }
            }
            throw new IllegalArgumentException(schema + ": " + name + " has no " + type);
        }

        /** {@code count * size}, refused if no frame can carry it; a uint64's largest values read as negative. */
        private long bounded(final long count, final long size, final String name, final String type) {
            if (size > 0 && (count < 0 || count > FrameLayer.MAX_PAYLOAD_LENGTH / size)) {
                throw new IllegalArgumentException(schema + ": " + name + " may hold " + Long.toUnsignedString(count) +
                                                   (size == 1 ? "" : " entries of " + size) + " bytes, above " +
                                                   FrameLayer.MAX_PAYLOAD_LENGTH + ": give its " + type +
                                                   " type a lower maxValue");
            }
            return count * size;
        }

        private void skipTo(final Signal signal) {
            while (tokens.get(index).signal() != signal) {
                index++;
            }
            index++;
        }
    }
}
