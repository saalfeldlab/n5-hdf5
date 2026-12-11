package org.janelia.saalfeldlab.n5.hdf5;

import ch.systemsx.cisd.hdf5.HDF5EnumerationType;
import ch.systemsx.cisd.hdf5.HDF5EnumerationValue;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.janelia.saalfeldlab.n5.ByteArrayDataBlock;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.HierarchyStore;
import org.janelia.saalfeldlab.n5.N5Dialect;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link Hdf5Dialect} with {@link Hdf5HierarchyStore}.
 * <p>
 * N5 semantics on HDF5 are covered by {@link N5HDF5Test} (through {@code
 * AbstractN5Test}). What is tested here is what the old reader/writer do not
 * have: the virtual "attributes.json" that the store synthesizes for generic
 * {@link HierarchyStore} consumers, and that a plain {@link N5Dialect} on that
 * view sees an N5-shaped container.
 */
public class Hdf5DialectTest {

	@Rule
	public TemporaryFolder tempDir = new TemporaryFolder();

	private static final long[] dimensions = {10, 20, 30};

	private static final int[] blockSize = {5, 5, 5};

	private static final N5DirectoryPath GROUP = N5DirectoryPath.of("group");

	private static final N5DirectoryPath DATASET = N5DirectoryPath.of("group/data");

	private N5HDF5Writer createContainer() throws IOException {

		final N5HDF5Writer h5 = new N5HDF5Writer(new File(tempDir.getRoot(), "test.hdf5").getCanonicalPath());
		h5.createGroup("group");
		h5.setAttribute("group", "int", 42);
		h5.setAttribute("group", "string", "value");
		h5.setAttribute("group", "nested/key", "structured");
		h5.createDataset("group/data", new DatasetAttributes(dimensions, blockSize, DataType.UINT8, new RawCompression()));
		return h5;
	}

	@Test
	public void testAttributesJsonView() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final HierarchyStore store = h5.getContainerDialect().getHierarchyStore();
			final Gson gson = h5.getContainerDialect().getGson();

			/* native attributes and the N5_JSON_ROOT tree are merged into one view */
			final JsonObject group = store
					.readAttributesJson(GROUP, ATTRIBUTES_JSON, gson)
					.getAsJsonObject();
			assertEquals(42, group.get("int").getAsInt());
			assertEquals("value", group.get("string").getAsString());
			assertEquals("structured", group.getAsJsonObject("nested").get("key").getAsString());

			/* the derived dataset attributes are part of the view of a dataset */
			final JsonObject dataset = store
					.readAttributesJson(DATASET, ATTRIBUTES_JSON, gson)
					.getAsJsonObject();
			assertArrayEquals(dimensions, gson.fromJson(dataset.get("dimensions"), long[].class));
			assertArrayEquals(blockSize, gson.fromJson(dataset.get("blockSize"), int[].class));
			assertEquals(DataType.UINT8, gson.fromJson(dataset.get("dataType"), DataType.class));
			assertTrue(dataset.has("compression"));
		}
	}

	/**
	 * A hierarchy harvested from the store is N5-shaped, so a plain {@link
	 * N5Dialect} over it resolves groups, datasets, and attributes. This is what
	 * {@link Hdf5Dialect#withStore} falls back to for a foreign store, and what
	 * a translated (in-memory) hierarchy would be read through.
	 */
	@Test
	public void testN5DialectOverStore() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final ContainerDialect n5 = new N5Dialect(dialect.getHierarchyStore(), dialect.getGson());

			assertTrue(n5.groupExists(GROUP));
			assertTrue(n5.datasetExists(DATASET));
			assertArrayEquals(new String[]{"data"}, n5.list(GROUP));
			/* a dataset is a directory with no children, not an error */
			assertArrayEquals(new String[0], n5.list(DATASET));
			assertThrows(N5NoSuchKeyException.class, () -> n5.list(N5DirectoryPath.of("nope")));
			assertEquals("value", n5.getAttribute(GROUP, "string", String.class));
			assertArrayEquals(dimensions, n5.getDatasetAttributes(DATASET).getDimensions());
		}
	}

	/**
	 * The store is a read-only view: its {@code HierarchyStore} write methods
	 * throw rather than corrupt the container. Most importantly, a {@link
	 * N5Dialect} on it cannot create a "dataset" that is really a group with
	 * dataset attributes and no data behind it.
	 */
	@Test
	public void testStoreWritesThrow() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final HierarchyStore store = dialect.getHierarchyStore();
			final Gson gson = dialect.getGson();
			final N5DirectoryPath ghost = N5DirectoryPath.of("ghost");

			assertThrows(UnsupportedOperationException.class, () -> store.createDirectories(ghost));
			assertThrows(UnsupportedOperationException.class, () -> store.removeDirectory(GROUP));
			assertThrows(UnsupportedOperationException.class,
					() -> store.writeAttributesJson(GROUP, ATTRIBUTES_JSON, new JsonObject(), gson));
			assertThrows(UnsupportedOperationException.class, () -> store.removeAttributesJson(GROUP, ATTRIBUTES_JSON));

			final ContainerDialect n5 = new N5Dialect(store, gson);
			assertThrows(UnsupportedOperationException.class,
					() -> n5.createDataset(ghost, new DatasetAttributes(dimensions, blockSize, DataType.UINT8, new RawCompression())));
			assertThrows(UnsupportedOperationException.class, () -> n5.setAttribute(GROUP, "int", 7));

			/* nothing of the above changed the container */
			assertFalse(h5.exists("ghost"));
			assertEquals(42, (int)h5.getAttribute("group", "int", int.class));
			assertEquals(int.class, dialect.listAttributes(GROUP).get("int"));
		}
	}

	@Test
	public void testWithStoreKeepsHdf5Semantics() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final ContainerDialect copy = dialect.withStore(dialect.getHierarchyStore());

			assertTrue(copy instanceof Hdf5Dialect);
			/* HDF5 attribute types survive, where the json view would say long */
			assertEquals(int.class, copy.listAttributes(GROUP).get("int"));
		}
	}

	/**
	 * JHDF5 keeps metadata of its own in attributes named {@code __LIKE_THIS__}
	 * and hides them from {@code getAttributeNames}. They must stay invisible to
	 * both attribute views, and must survive setting the root attribute — which
	 * deletes every attribute it can see.
	 */
	@Test
	public void testInternalHdf5AttributesAreHidden() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.writer.int32().setAttr("/group", "__INTERNAL__", 7);

			assertFalse(h5.listAttributes("group").containsKey("__INTERNAL__"));
			assertEquals(int.class, h5.listAttributes("group").get("int"));

			final JsonObject attributes = h5.getAttributes("group").getAsJsonObject();
			assertFalse(attributes.has("__INTERNAL__"));
			assertEquals(42, attributes.get("int").getAsInt());

			/* setting the root attribute replaces the user attributes, and only those */
			final Map<String, Object> replacement = new HashMap<>();
			replacement.put("only", "this");
			h5.setAttribute("group", "/", replacement);

			final JsonObject afterRoot = h5.getAttributes("group").getAsJsonObject();
			assertEquals("this", afterRoot.get("only").getAsString());
			assertFalse(afterRoot.has("int"));
			assertFalse(afterRoot.has("__INTERNAL__"));
			assertTrue(h5.writer.object().getAllAttributeNames("/group").contains("__INTERNAL__"));
		}
	}

	/**
	 * {@code a\/b} is the N5 spelling of an attribute <em>named</em> {@code a/b},
	 * and HDF5 attribute names are opaque strings, so that name is stored
	 * natively under its unescaped spelling. The same key read back returns it,
	 * and the unescaped {@code a/b} keeps its N5 meaning (the path {@code a} to
	 * {@code b}), so a name and a path of the same spelling coexist.
	 * <p>
	 * NB: {@code listAttributes} and the merged view report the literal
	 * (unescaped) name {@code a/b}, as N5 does for {@code {"a/b":1}} in an
	 * attributes.json -- feeding that back to {@code getAttribute} means the path.
	 * Escaping on output needs an escaping helper in n5 core.
	 */
	@Test
	public void testEscapedAttributeNamesAreNative() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.setAttribute("group", "a\\/b", 5);

			assertTrue(h5.writer.object().getAttributeNames("/group").contains("a/b"));
			assertEquals(5, (int)h5.getAttribute("group", "a\\/b", int.class));
			/* the path a -> b is a different attribute, and does not exist yet */
			assertNull(h5.getAttribute("group", "a/b", int.class));

			h5.setAttribute("group", "a/b", 7);
			assertEquals(5, (int)h5.getAttribute("group", "a\\/b", int.class));
			assertEquals(7, (int)h5.getAttribute("group", "a/b", int.class));

			/* both are visible, under their literal names */
			final Map<String, Class<?>> classes = h5.listAttributes("group");
			assertEquals(int.class, classes.get("a/b"));
			assertTrue(classes.containsKey("a"));
			final JsonObject merged = h5.getAttributes("group").getAsJsonObject();
			assertEquals(5, merged.get("a/b").getAsInt());
			assertEquals(7, merged.getAsJsonObject("a").get("b").getAsInt());

			/* removing the name leaves the path alone */
			assertTrue(h5.removeAttribute("group", "a\\/b"));
			assertFalse(h5.writer.object().getAttributeNames("/group").contains("a/b"));
			assertNull(h5.getAttribute("group", "a\\/b", int.class));
			assertEquals(7, (int)h5.getAttribute("group", "a/b", int.class));
		}
	}

	/**
	 * The same for {@code \[}, which distinguishes the attribute named {@code
	 * c[0]} from element 0 of the array {@code c}. A backslash that escapes
	 * nothing is part of the name (N5 has no {@code \\} escape yet).
	 */
	@Test
	public void testEscapedArrayIndexAndBackslashInNames() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.setAttribute("group", "c\\[0]", "x");
			h5.setAttribute("group", "c[0]", 3);

			assertTrue(h5.writer.object().getAttributeNames("/group").contains("c[0]"));
			assertEquals("x", h5.getAttribute("group", "c\\[0]", String.class));
			assertEquals(3, (int)h5.getAttribute("group", "c[0]", int.class));

			h5.setAttribute("group", "d\\b", 1);
			assertTrue(h5.writer.object().getAttributeNames("/group").contains("d\\b"));
			assertEquals(1, (int)h5.getAttribute("group", "d\\b", int.class));
		}
	}

	/**
	 * An attribute whose name contains {@code /} or {@code [} written by some
	 * other HDF5 tool is reachable, and removable, under its escaped N5 name.
	 * A key that is an attribute <em>path</em> never resolves to such a name.
	 */
	@Test
	public void testForeignNativeAttributeNames() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.writer.int32().setAttr("/group", "a/b", 5);
			h5.writer.int32().setAttr("/group", "[0]", 6);

			assertEquals(5, (int)h5.getAttribute("group", "a\\/b", int.class));
			assertEquals(6, (int)h5.getAttribute("group", "\\[0]", int.class));
			/* paths, not names: a -> b, and element 0 of the root */
			assertNull(h5.getAttribute("group", "a/b", int.class));
			assertNull(h5.getAttribute("group", "[0]", int.class));

			assertTrue(h5.removeAttribute("group", "a\\/b"));
			assertFalse(h5.writer.object().getAttributeNames("/group").contains("a/b"));
		}
	}

	/**
	 * A value with no native HDF5 representation goes into the {@code
	 * N5_JSON_ROOT} tree, where {@code GsonUtils} unescapes the key the same way
	 * -- so both halves agree on which attribute a name denotes.
	 */
	@Test
	public void testEscapedAttributeNameFallsBackToJson() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final Map<String, Object> structured = new HashMap<>();
			structured.put("x", 1);
			h5.setAttribute("group", "a\\/b", structured);

			assertFalse(h5.writer.object().getAttributeNames("/group").contains("a/b"));
			assertEquals(1, h5.getAttribute("group", "a\\/b", JsonObject.class).get("x").getAsInt());
			assertEquals(1, h5.getAttribute("group", "a\\/b/x", int.class).intValue());
			assertTrue(h5.listAttributes("group").containsKey("a/b"));
			assertEquals(1, h5.getAttributes("group").getAsJsonObject()
					.getAsJsonObject("a/b").get("x").getAsInt());

			assertTrue(h5.removeAttribute("group", "a\\/b"));
			assertNull(h5.getAttribute("group", "a\\/b", JsonObject.class));
		}
	}

	/**
	 * An {@code N5_JSON_ROOT} attribute that is empty, cannot be parsed, or is
	 * not a json object, is reported as {@code N5JsonParseException} by
	 * everything that reads it, and is not overwritten.
	 */
	@Test
	public void testMalformedJsonRoot() throws IOException {

		for (final String malformed : new String[] {"", "{\"a\":", "{\"a\":1} trailing", "[1,2]", "5", "null"}) {
			new File(tempDir.getRoot(), "test.hdf5").delete();
			try (final N5HDF5Writer h5 = createContainer()) {

				h5.writer.string().setAttr("/group", "N5_JSON_ROOT", malformed);
				final ContainerDialect dialect = h5.getContainerDialect();
				final String msg = "N5_JSON_ROOT = '" + malformed + "'";

				assertThrows(msg, N5JsonParseException.class, () -> dialect.getAttribute(GROUP, "nested/key", String.class));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.getAttributes(GROUP));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.listAttributes(GROUP));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.setAttribute(GROUP, "x/y", 1));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.removeAttribute(GROUP, "nested"));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.removeAttribute(GROUP, "nested", JsonObject.class));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.removeAttribute(GROUP, "/"));
				assertThrows(msg, N5JsonParseException.class, () -> dialect.removeAttribute(GROUP, "int"));
				assertThrows(msg, N5JsonParseException.class,
						() -> dialect.getHierarchyStore().readAttributesJson(GROUP, ATTRIBUTES_JSON, dialect.getGson()));

				/* native attributes are still readable */
				assertEquals(msg, 42, (int)dialect.getAttribute(GROUP, "int", int.class));

				/* nothing was overwritten */
				assertEquals(msg, malformed, h5.writer.string().getAttr("/group", "N5_JSON_ROOT"));
			}
		}
	}

	/**
	 * Failures are reported as {@code N5IOException}, not as raw JHDF5
	 * exceptions: writing attributes of a missing path, and creating a group or
	 * dataset underneath a dataset.
	 */
	@Test
	public void testExpectedFailuresAreN5IOException() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final N5DirectoryPath missing = N5DirectoryPath.of("missing");
			final N5DirectoryPath underDataset = DATASET.resolve("child").asDirectory();

			assertThrows(N5IOException.class, () -> dialect.setAttribute(missing, "a", 1));
			assertThrows(N5IOException.class, () -> dialect.createGroup(underDataset));
			assertThrows(N5IOException.class,
					() -> dialect.createDataset(underDataset, h5.getConvertedDatasetAttributes(
							new DatasetAttributes(dimensions, blockSize, DataType.UINT8, new RawCompression()))));
			assertFalse(h5.exists("missing"));
			assertFalse(h5.exists("group/data/child"));
		}
	}

	public static class Compound {
		public int a = 1;
		public double b = 2;
	}

	/**
	 * Native attributes of unsupported HDF5 types (here enum and compound, as
	 * other tools may write them) are treated as absent, and do not make the
	 * other attributes unreadable.
	 */
	@Test
	public void testUnsupportedAttributeTypesAreAbsent() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final HDF5EnumerationType enumType = h5.writer.enumeration().getType("E", new String[] {"A", "B"});
			h5.writer.enumeration().setAttr("/group", "enum", new HDF5EnumerationValue(enumType, "A"));
			h5.writer.compound().setAttr("/group", "compound", new Compound());

			final ContainerDialect dialect = h5.getContainerDialect();
			assertNull(dialect.getAttribute(GROUP, "enum", Object.class));
			assertNull(dialect.getAttribute(GROUP, "compound", JsonElement.class));

			final JsonObject attributes = dialect.getAttributes(GROUP);
			assertFalse(attributes.has("enum"));
			assertFalse(attributes.has("compound"));
			assertEquals(42, attributes.get("int").getAsInt());

			final Map<String, Class<?>> classes = dialect.listAttributes(GROUP);
			assertFalse(classes.containsKey("enum"));
			assertFalse(classes.containsKey("compound"));
			assertEquals(int.class, classes.get("int"));
		}
	}

	/**
	 * From 2019 to 2022, n5-hdf5 wrote structured attributes as native string
	 * attributes holding json. Requested as a non-string type, a native string
	 * is parsed as json (or taken as a json string if it is not valid json).
	 */
	@Test
	public void testLegacyJsonStringAttributes() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.writer.string().setAttr("/group", "legacy", "{\"x\":1,\"y\":[1,2]}");
			h5.writer.string().setAttr("/group", "five", "5");
			h5.writer.string().setAttr("/group", "plain", "hello world");
			h5.writer.string().setAttr("/group", "empty", "");

			final ContainerDialect dialect = h5.getContainerDialect();

			/* requested as a string, the raw string is returned */
			assertEquals("{\"x\":1,\"y\":[1,2]}", dialect.getAttribute(GROUP, "legacy", String.class));
			assertEquals("5", dialect.getAttribute(GROUP, "five", Object.class));

			/* otherwise, it is parsed as json */
			final JsonObject legacy = dialect.getAttribute(GROUP, "legacy", JsonObject.class);
			assertEquals(1, legacy.get("x").getAsInt());
			final Map<?, ?> legacyMap = dialect.getAttribute(GROUP, "legacy", Map.class);
			assertEquals(2, legacyMap.size());
			final int five = dialect.getAttribute(GROUP, "five", int.class);
			assertEquals(5, five);
			assertEquals(new JsonPrimitive("hello world"), dialect.getAttribute(GROUP, "plain", JsonElement.class));
			assertEquals(new JsonPrimitive(""), dialect.getAttribute(GROUP, "empty", JsonElement.class));
			assertThrows(N5ClassCastException.class, () -> dialect.getAttribute(GROUP, "empty", Integer.class));

			/* the merged view parses, too */
			final JsonObject attributes = dialect.getAttributes(GROUP);
			assertEquals(1, attributes.getAsJsonObject("legacy").get("x").getAsInt());
			assertEquals(new JsonPrimitive(5), attributes.get("five"));
			assertEquals(new JsonPrimitive("hello world"), attributes.get("plain"));
		}
	}

	/**
	 * A native attribute requested as {@code String} is returned as its json
	 * text, as {@code GsonUtils.parseAttributeElement} does for a json value
	 * in N5.
	 */
	@Test
	public void testNativeAttributeAsString() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.setAttribute("group", "array", new int[] {1, 2});

			final ContainerDialect dialect = h5.getContainerDialect();
			assertEquals("[1,2]", dialect.getAttribute(GROUP, "array", String.class));
			assertEquals("42", dialect.getAttribute(GROUP, "int", String.class));
		}
	}

	/**
	 * A dataset cannot have children, so {@code createDataset} on a group with
	 * children throws, and leaves it unchanged. A group without children is
	 * replaced by a dataset.
	 */
	@Test
	public void testCreateDatasetOfGroup() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final DatasetAttributes attributes = h5.getConvertedDatasetAttributes(
					new DatasetAttributes(new long[] {4, 6}, new int[] {2, 3}, DataType.INT16, new RawCompression()));

			/* a group with children */
			assertThrows(N5IOException.class, () -> dialect.createDataset(GROUP, attributes));
			assertFalse(dialect.datasetExists(GROUP));
			assertTrue(dialect.datasetExists(DATASET));
			assertEquals(42, (int) dialect.getAttribute(GROUP, "int", int.class));

			/* a group without children */
			final N5DirectoryPath empty = N5DirectoryPath.of("group/empty");
			dialect.createGroup(empty);
			dialect.createDataset(empty, attributes);
			assertTrue(dialect.datasetExists(empty));
			assertArrayEquals(new long[] {4, 6}, dialect.getDatasetAttributes(empty).getDimensions());
			assertEquals(DataType.INT16, dialect.getDatasetAttributes(empty).getDataType());

			/* an unsupported data type throws before the existing dataset is deleted */
			final DatasetAttributes unsupported = h5.getConvertedDatasetAttributes(
					new DatasetAttributes(new long[] {4, 6}, new int[] {2, 3}, DataType.OBJECT, new RawCompression()));
			assertThrows(IllegalArgumentException.class, () -> dialect.createDataset(empty, unsupported));
			assertTrue(dialect.datasetExists(empty));
			assertEquals(DataType.INT16, dialect.getDatasetAttributes(empty).getDataType());
		}
	}

	/**
	 * Removing a path that does not exist does nothing. Removing the root
	 * closes and deletes the HDF5 file.
	 */
	@Test
	public void testRemove() throws IOException {

		final File file = new File(tempDir.getRoot(), "test.hdf5");
		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();

			assertTrue(dialect.remove(N5DirectoryPath.of("missing")));
			assertTrue(dialect.remove(N5DirectoryPath.of("group/data/missing")));
			assertTrue(dialect.datasetExists(DATASET));

			assertTrue(file.exists());
			assertTrue(dialect.remove(N5DirectoryPath.of("")));
			assertFalse(file.exists());
		}
	}

	/**
	 * Removing a group must evict the datasets underneath it from the {@code
	 * OpenDataSetCache}. Otherwise, after re-creating a dataset, chunk IO goes
	 * through the stale id of the deleted one (and writes are lost).
	 */
	@Test
	public void testRemoveGroupEvictsCachedDatasets() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final DatasetAttributes attributes = new DatasetAttributes(new long[] {4}, new int[] {4}, DataType.INT8, new RawCompression());
			h5.createDataset("g/d", attributes);
			h5.writeBlock("g/d", attributes, new ByteArrayDataBlock(new int[] {4}, new long[] {0}, new byte[] {1, 1, 1, 1}));
			h5.readBlock("g/d", attributes, 0); // caches the open dataset

			h5.remove("g");
			h5.createDataset("g/d", attributes);
			h5.writeBlock("g/d", attributes, new ByteArrayDataBlock(new int[] {4}, new long[] {0}, new byte[] {9, 9, 9, 9}));

			assertArrayEquals(new byte[] {9, 9, 9, 9}, (byte[]) h5.readBlock("g/d", attributes, 0).getData());
		}
		try (final N5HDF5Reader fresh = new N5HDF5Reader(new File(tempDir.getRoot(), "test.hdf5").getCanonicalPath())) {
			final DatasetAttributes attributes = fresh.getDatasetAttributes("g/d");
			assertArrayEquals(new byte[] {9, 9, 9, 9}, (byte[]) fresh.readBlock("g/d", attributes, 0).getData());
		}
	}

	/**
	 * The native attribute {@code N5_JSON_ROOT} holds the json tree, and is not
	 * visible as an attribute. But "N5_JSON_ROOT" is an ordinary attribute
	 * name: such an attribute is stored in the json tree (and loses its HDF5
	 * type), so it does not clobber the tree.
	 */
	@Test
	public void testJsonRootIsAnOrdinaryName() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			assertTrue(h5.writer.object().hasAttribute("/group", "N5_JSON_ROOT"));

			/* the native attribute is not visible */
			assertNull(dialect.getAttribute(GROUP, "N5_JSON_ROOT", JsonElement.class));
			assertFalse(dialect.getAttributes(GROUP).has("N5_JSON_ROOT"));
			assertFalse(dialect.listAttributes(GROUP).containsKey("N5_JSON_ROOT"));

			/* an attribute of that name goes into the json tree */
			dialect.setAttribute(GROUP, "N5_JSON_ROOT", 5);
			assertEquals(5, (int) dialect.getAttribute(GROUP, "N5_JSON_ROOT", int.class));
			assertEquals(5, dialect.getAttributes(GROUP).get("N5_JSON_ROOT").getAsInt());
			assertEquals("structured", dialect.getAttribute(GROUP, "nested/key", String.class));

			assertTrue(dialect.removeAttribute(GROUP, "N5_JSON_ROOT"));
			assertNull(dialect.getAttribute(GROUP, "N5_JSON_ROOT", JsonElement.class));
			assertEquals("structured", dialect.getAttribute(GROUP, "nested/key", String.class));
		}
	}

	/**
	 * The dataset attributes of an HDF5 dataset are not attributes, and
	 * "dimensions" etc. are ordinary attribute names. The N5-shaped {@code
	 * HierarchyStore} view maps the dataset attributes into the virtual
	 * attributes.json, shadowing attributes of the same name.
	 */
	@Test
	public void testDatasetAttributesAreNotAttributes() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			dialect.setAttribute(DATASET, "user", 1);

			assertNull(dialect.getAttribute(DATASET, "dimensions", long[].class));
			assertEquals(Collections.singleton("user"), dialect.listAttributes(DATASET).keySet());
			assertEquals(Collections.singleton("user"), dialect.getAttributes(DATASET).keySet());

			dialect.setAttribute(DATASET, "dimensions", "mine");
			assertEquals("mine", dialect.getAttribute(DATASET, "dimensions", String.class));
			assertArrayEquals(dimensions, dialect.getDatasetAttributes(DATASET).getDimensions());

			/* the N5-shaped view shows the dataset attributes */
			final JsonObject view = dialect.getHierarchyStore()
					.readAttributesJson(DATASET, ATTRIBUTES_JSON, dialect.getGson())
					.getAsJsonObject();
			assertArrayEquals(dimensions, dialect.getGson().fromJson(view.get("dimensions"), long[].class));
			assertEquals(1, view.get("user").getAsInt());

			final ContainerDialect n5 = new N5Dialect(dialect.getHierarchyStore(), dialect.getGson());
			assertArrayEquals(dimensions, n5.getAttribute(DATASET, "dimensions", long[].class));
			assertArrayEquals(dimensions, n5.getDatasetAttributes(DATASET).getDimensions());
		}
	}

	/**
	 * Every top-level attribute name is stored in exactly one place, either as a
	 * native attribute or in the json tree. Setting a name natively removes it
	 * from the json tree (so it does not reappear after removing the native
	 * attribute), and setting a path into the json tree replaces a native
	 * attribute (as in N5).
	 */
	@Test
	public void testSetAttributeNativeAndJson() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final Map<String, Object> structured = new HashMap<>();
			structured.put("x", 1);

			/* json, then native: the json value does not shadow */
			dialect.setAttribute(GROUP, "k", structured);
			dialect.setAttribute(GROUP, "k", 42);
			assertEquals(42, (int) dialect.getAttribute(GROUP, "k", int.class));
			assertTrue(dialect.removeAttribute(GROUP, "k"));
			assertNull(dialect.getAttribute(GROUP, "k", JsonElement.class));

			/* native, then a path into it */
			dialect.setAttribute(GROUP, "k", 42);
			dialect.setAttribute(GROUP, "k/x", 1);
			assertFalse(h5.writer.object().hasAttribute("/group", "k"));
			assertEquals(1, (int) dialect.getAttribute(GROUP, "k/x", int.class));
			assertEquals(json("{\"x\":1}"), dialect.getAttribute(GROUP, "k", JsonObject.class));
		}
	}

	/**
	 * Setting the attributes to something other than a json object throws
	 * {@code IllegalArgumentException}, and nothing is written.
	 */
	@Test
	public void testSetAttributeNonObject() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final JsonObject before = dialect.getAttributes(GROUP);

			assertThrows(IllegalArgumentException.class, () -> dialect.setAttribute(GROUP, "/", 5));
			assertThrows(IllegalArgumentException.class, () -> dialect.setAttribute(GROUP, "[0]", 5));
			assertThrows(IllegalArgumentException.class, () -> dialect.setAttribute(GROUP, "[0]/a", 5));
			assertEquals(before, dialect.getAttributes(GROUP));
			assertEquals(42, (int) dialect.getAttribute(GROUP, "int", int.class));
		}
	}

	/**
	 * With a malformed {@code N5_JSON_ROOT}, also a native write throws, and
	 * nothing is written.
	 */
	@Test
	public void testSetNativeAttributeWithMalformedJsonRoot() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			h5.writer.string().setAttr("/group", "N5_JSON_ROOT", "{\"a\":");
			final ContainerDialect dialect = h5.getContainerDialect();

			assertThrows(N5JsonParseException.class, () -> dialect.setAttribute(GROUP, "int", 7));
			assertEquals(42, (int) dialect.getAttribute(GROUP, "int", int.class));
		}
	}

	/**
	 * {@code removeAttribute(path, "/")} removes all attributes (both
	 * overloads), and returns {@code false}/{@code null} if there are none.
	 */
	@Test
	public void testRemoveAllAttributes() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();

			/* not readable as the requested type: nothing is removed */
			assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(GROUP, "/", Integer.class));
			assertEquals(42, (int) dialect.getAttribute(GROUP, "int", int.class));

			final JsonObject all = dialect.getAttributes(GROUP);
			assertEquals(all, dialect.removeAttribute(GROUP, "/", JsonObject.class));
			assertTrue(dialect.getAttributes(GROUP).isEmpty());
			assertNull(dialect.removeAttribute(GROUP, "/", JsonObject.class));

			dialect.setAttribute(GROUP, "int", 42);
			assertTrue(dialect.removeAttribute(GROUP, "/"));
			assertTrue(dialect.getAttributes(GROUP).isEmpty());
			assertFalse(dialect.removeAttribute(GROUP, "/"));
		}
	}

	/**
	 * A json {@code null} is a valid value of any type: the typed {@code
	 * removeAttribute} removes it (returning {@code null}, or {@code JsonNull}
	 * for {@code JsonElement}). An attribute that cannot be read as the
	 * requested type is not removed.
	 */
	@Test
	public void testRemoveAttributeTyped() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			// NB: Gson does not serialize nulls by default (rewriting the json
			// tree drops them, as in N5), so write the json tree directly.
			final String withNull = "{\"nested\":{\"key\":\"structured\"},\"n\":null}";
			final ContainerDialect dialect = h5.getContainerDialect();

			h5.writer.string().setAttr("/group", "N5_JSON_ROOT", withNull);
			assertTrue(dialect.getAttributes(GROUP).has("n"));
			assertNull(dialect.removeAttribute(GROUP, "n", Integer.class));
			assertFalse(dialect.getAttributes(GROUP).has("n"));

			h5.writer.string().setAttr("/group", "N5_JSON_ROOT", withNull);
			assertEquals(JsonNull.INSTANCE, dialect.removeAttribute(GROUP, "n", JsonElement.class));
			assertFalse(dialect.getAttributes(GROUP).has("n"));

			assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(GROUP, "int", JsonObject.class));
			assertEquals(42, (int) dialect.getAttribute(GROUP, "int", int.class));
			assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(GROUP, "nested", Integer.class));
			assertEquals("structured", dialect.getAttribute(GROUP, "nested/key", String.class));

			assertEquals(42, (int) dialect.removeAttribute(GROUP, "int", Integer.class));
			assertNull(dialect.getAttribute(GROUP, "int", Integer.class));
		}
	}

	/**
	 * {@code setAttributes} with a {@code null} or empty map changes nothing,
	 * but the path must be a group or dataset.
	 */
	@Test
	public void testSetAttributesNullOrEmpty() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final JsonObject before = dialect.getAttributes(GROUP);

			dialect.setAttributes(GROUP, null);
			dialect.setAttributes(GROUP, Collections.emptyMap());
			assertEquals(before, dialect.getAttributes(GROUP));

			final N5DirectoryPath missing = N5DirectoryPath.of("missing");
			assertThrows(N5IOException.class, () -> dialect.setAttributes(missing, null));
			assertThrows(N5IOException.class, () -> dialect.setAttributes(missing, Collections.emptyMap()));
		}
	}

	/**
	 * {@code setAttributes} applies all entries before writing anything. If
	 * the result is not a json object, nothing is written, also not the
	 * entries before the offending one. Only the result counts (as in N5): an
	 * intermediate non-object is fine.
	 */
	@Test
	public void testSetAttributesAllOrNothing() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();
			final JsonObject before = dialect.getAttributes(GROUP);

			final Map<String, Object> invalid = new LinkedHashMap<>();
			invalid.put("a", 1);
			invalid.put("b", Collections.singletonMap("x", 1));
			invalid.put("/", 5);
			assertThrows(IllegalArgumentException.class, () -> dialect.setAttributes(GROUP, invalid));
			assertEquals(before, dialect.getAttributes(GROUP));

			/* "/" = 5 followed by a key replaces the non-object root with an object */
			final Map<String, Object> native5 = new LinkedHashMap<>();
			native5.put("/", 5);
			native5.put("x", 1);
			dialect.setAttributes(GROUP, native5);
			assertEquals(json("{\"x\":1}"), dialect.getAttributes(GROUP));
			assertEquals(int.class, dialect.listAttributes(GROUP).get("x"));

			final Map<String, Object> json5 = new LinkedHashMap<>();
			json5.put("/", 5);
			json5.put("y", Collections.singletonMap("z", 2));
			dialect.setAttributes(GROUP, json5);
			assertEquals(json("{\"y\":{\"z\":2}}"), dialect.getAttributes(GROUP));
		}
	}

	/**
	 * Entries of {@code setAttributes} are applied in order, and each top-level
	 * name ends up in exactly one place.
	 */
	@Test
	public void testSetAttributesOrder() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final ContainerDialect dialect = h5.getContainerDialect();

			final Map<String, Object> nativeThenPath = new LinkedHashMap<>();
			nativeThenPath.put("k", 42);
			nativeThenPath.put("k/x", 1);
			dialect.setAttributes(GROUP, nativeThenPath);
			assertFalse(h5.writer.object().hasAttribute("/group", "k"));
			assertEquals(json("{\"x\":1}"), dialect.getAttribute(GROUP, "k", JsonObject.class));

			final Map<String, Object> pathThenNative = new LinkedHashMap<>();
			pathThenNative.put("m/x", 1);
			pathThenNative.put("m", 42);
			dialect.setAttributes(GROUP, pathThenNative);
			assertEquals(42, (int) dialect.getAttribute(GROUP, "m", int.class));
			assertTrue(dialect.removeAttribute(GROUP, "m"));
			assertNull(dialect.getAttribute(GROUP, "m", JsonElement.class));
		}
	}

	/**
	 * Dataset attributes are converted to {@code Hdf5DatasetAttributes}: the N5
	 * compression is raw (HDF5 compresses), and the requested compression
	 * becomes the native compression. So {@code createDataset} returns what
	 * {@code getDatasetAttributes} returns, except for the native compression,
	 * which is unknown for an existing dataset. {@code Hdf5Dialect.createDataset}
	 * requires {@code Hdf5DatasetAttributes}.
	 */
	@Test
	public void testHdf5DatasetAttributes() throws IOException {

		try (final N5HDF5Writer h5 = createContainer()) {

			final DatasetAttributes requested = new DatasetAttributes(new long[] {10, 20}, new int[] {5, 5}, DataType.UINT16, new GzipCompression());
			final Hdf5DatasetAttributes created = (Hdf5DatasetAttributes) h5.createDataset("d", requested);
			final Hdf5DatasetAttributes stored = (Hdf5DatasetAttributes) h5.getDatasetAttributes("d");

			assertArrayEquals(stored.getDimensions(), created.getDimensions());
			assertArrayEquals(stored.getBlockSize(), created.getBlockSize());
			assertEquals(stored.getDataType(), created.getDataType());
			assertTrue(created.getCompression() instanceof RawCompression);
			assertTrue(stored.getCompression() instanceof RawCompression);

			assertEquals(Hdf5DatasetAttributes.NativeCompression.DEFLATE, created.getNativeCompression());
			assertEquals(Hdf5DatasetAttributes.NativeCompression.UNKNOWN, stored.getNativeCompression());
			assertEquals(Hdf5DatasetAttributes.NativeCompression.NONE,
					h5.getConvertedDatasetAttributes(new DatasetAttributes(new long[] {1}, new int[] {1}, DataType.INT8)).getNativeCompression());

			/* withDimensions keeps the subclass */
			final Hdf5DatasetAttributes resized = created.withDimensions(new long[] {3, 4});
			assertArrayEquals(new long[] {3, 4}, resized.getDimensions());
			assertEquals(Hdf5DatasetAttributes.NativeCompression.DEFLATE, resized.getNativeCompression());

			/* the dialect requires Hdf5DatasetAttributes */
			assertThrows(IllegalArgumentException.class,
					() -> h5.getContainerDialect().createDataset(N5DirectoryPath.of("e"), requested));
			assertFalse(h5.exists("e"));
		}
	}

	private static JsonObject json(final String json) {

		return JsonParser.parseString(json).getAsJsonObject();
	}
}
