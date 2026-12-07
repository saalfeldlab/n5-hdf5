package org.janelia.saalfeldlab.n5.hdf5;

import ch.systemsx.cisd.hdf5.HDF5DataSetInformation;
import ch.systemsx.cisd.hdf5.HDF5DataTypeInformation;
import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5GenericStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import ch.systemsx.cisd.hdf5.IHDF5Writer;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;
import java.io.File;
import java.lang.reflect.Array;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.GsonUtils;
import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.N5URI;
import org.janelia.saalfeldlab.n5.hdf5.Hdf5DatasetAttributes.NativeCompression;

import static org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import static org.janelia.saalfeldlab.n5.hdf5.N5HDF5Util.reorder;
import static org.janelia.saalfeldlab.n5.hdf5.N5HDF5Util.toDataType;

/**
 * The open HDF5 file, as seen by {@link Hdf5Dialect}: groups, datasets, and
 * their attributes, with HDF5 semantics.
 * <ul>
 * <li>Groups and datasets are different kinds of objects. A dataset is not a
 * group, and cannot have children.</li>
 * <li>Attributes are the user's attributes only: native HDF5 attributes, with
 * values that have no native HDF5 representation stored as json in a single
 * {@code N5_JSON_ROOT} string attribute. Native attributes keep their HDF5
 * type.</li>
 * <li>The dataset attributes (dimensions, block size, data type, compression)
 * are separate from the attributes. They are derived from the HDF5 dataset
 * ({@link #getDatasetAttributes}), and are not visible as attributes. An
 * attribute named, e.g., "dimensions" is an ordinary attribute.</li>
 * </ul>
 * NB: This is not the "container" in the N5 sense (that is {@code
 * N5HDF5Reader}/{@code N5HDF5Writer}), but the layer underneath {@code
 * Hdf5Dialect}. The N5-shaped view of it, for {@code N5Dialect}, is {@link
 * Hdf5HierarchyStore}.
 * <p>
 * It owns the HDF5 file (the JHDF5 reader/writer) and the {@code
 * OpenDataSetCache}, and closes them ({@link #close}). Removing the root
 * deletes the file ({@link #removeFile}).
 * <p>
 * Methods take {@code N5DirectoryPath}s. Write operations require that the
 * file was opened for writing. Unexpected failures of the HDF5 library are not
 * wrapped, and surface as JHDF5's unchecked {@code HDF5Exception}.
 */
class Hdf5Container {

	/**
	 * Attribute name under which attributes that have no native HDF5
	 * representation are stored as json.
	 */
	private static final String N5_JSON_ROOT_KEY = "N5_JSON_ROOT";

	private final IHDF5Reader reader;
	private final IHDF5Writer writer; // may be null

	private final OpenDataSetCache openDataSetCache;

	private final int[] defaultBlockSize;

	private final boolean overrideBlockSize;

	Hdf5Container(
			final IHDF5Reader reader,
			final OpenDataSetCache openDataSetCache,
			final int[] defaultBlockSize,
			final boolean overrideBlockSize) {

		this.reader = reader;
		this.writer = (reader instanceof IHDF5Writer) ? (IHDF5Writer) reader : null;

		this.openDataSetCache = openDataSetCache;
		this.defaultBlockSize = defaultBlockSize == null ? new int[0] : defaultBlockSize;
		this.overrideBlockSize = overrideBlockSize;
	}

	/**
	 * The default block size, used for datasets without chunks, and for all
	 * datasets if {@link #doesOverrideBlockSize()}. For dimensions beyond its
	 * length, and for dimensions where it is {@code <= 0}, the size of the
	 * dataset is used. (Not a copy.)
	 */
	int[] getDefaultBlockSize() {

		return defaultBlockSize;
	}

	/**
	 * Whether the default block size is reported for all datasets, instead of
	 * the chunk size of the HDF5 dataset.
	 */
	boolean doesOverrideBlockSize() {

		return overrideBlockSize;
	}

	/**
	 * The HDF5 path of {@code path}: the normalized path, with the root
	 * directory mapped to {@code "/"}.
	 */
	static String hdf5Path(final N5DirectoryPath path) {

		final String normalPath = path.normalPath();
		return normalPath.isEmpty() ? "/" : normalPath;
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ Lifecycle                                                             │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Close the {@code OpenDataSetCache} and the HDF5 file. Closing again does
	 * nothing.
	 */
	void close() {

		openDataSetCache.close();
		reader.close();
	}

	/**
	 * Close and delete the HDF5 file. This {@code Hdf5Container} cannot be used
	 * afterwards.
	 *
	 * @throws N5IOException
	 * 		if the file cannot be deleted
	 */
	void removeFile() throws N5IOException {

		final File file = reader.file().getFile();
		close();
		if (!file.delete())
			throw new N5IOException("Cannot delete " + file);
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ Hierarchy                                                             │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Whether {@code path} is a group or a dataset.
	 */
	boolean exists(final N5DirectoryPath path) {

		return reader.exists(hdf5Path(path));
	}

	boolean isGroup(final N5DirectoryPath path) {

		return reader.isGroup(hdf5Path(path));
	}

	boolean isDataset(final N5DirectoryPath path) {

		return reader.object().isDataSet(hdf5Path(path));
	}

	/**
	 * List the members (groups and datasets) of the group at {@code path}.
	 * <p>
	 * A dataset has no members and lists as empty.
	 *
	 * @throws N5NoSuchKeyException
	 * 		if {@code path} is not a group or dataset
	 */
	String[] list(final N5DirectoryPath path) throws N5IOException {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			throw new N5NoSuchKeyException("No such group or dataset: " + pathName);

		if (reader.object().isDataSet(pathName))
			return new String[0];

		try {
			return reader.object().getGroupMembers(pathName).toArray(new String[0]);
		} catch (final Exception e) {
			throw new N5IOException(e);
		}
	}

	/**
	 * Create an HDF5 group at {@code path}, and parent groups as necessary.
	 *
	 * @throws N5IOException
	 * 		if {@code path} exists but is not a group, or one of its parents is
	 * 		a dataset
	 */
	void createGroup(final N5DirectoryPath path) throws N5IOException {

		final String pathName = hdf5Path(path);
		if (reader.exists(pathName)) {
			if (!reader.isGroup(pathName))
				throw new N5IOException("\"" + pathName + "\" already exists and is not a group.");
		} else {
			requireNoDatasetParent(path);
			writer.object().createGroup(pathName);
		}
	}

	/**
	 * An HDF5 dataset cannot have children.
	 *
	 * @throws N5IOException
	 * 		if one of the parents of {@code path} is a dataset
	 */
	private void requireNoDatasetParent(final N5DirectoryPath path) throws N5IOException {

		for (N5DirectoryPath p = path.parent(); p != null; p = p.parent()) {
			final String parent = hdf5Path(p);
			// NB: A group cannot be underneath a dataset, so the parents of a group are not datasets either.
			if (reader.isGroup(parent))
				return;
			if (reader.object().isDataSet(parent))
				throw new N5IOException("Parent \"" + parent + "\" of \"" + hdf5Path(path) + "\" is a dataset");
		}
	}

	/**
	 * Delete the group or dataset at {@code path}, and evict it from the {@code OpenDataSetCache}.
	 * <p>
	 * If {@code path} does not exist, nothing happens.
	 * <p>
	 * NB: The root group cannot be deleted in HDF5. Deleting the root closes
	 * and deletes the HDF5 file (see {@link #removeFile}). This {@code
	 * Hdf5Container} cannot be used afterwards.
	 */
	void delete(final N5DirectoryPath path) throws N5IOException {

		final String hdf5Path = hdf5Path(path);
		if (hdf5Path.equals("/")) {
			removeFile();
			return;
		}

		if (reader.exists(hdf5Path))
			deleteObject(hdf5Path);
	}

	private void deleteObject(final String hdf5Path) {

		if (reader.object().isDataSet(hdf5Path))
			openDataSetCache.remove(hdf5Path);
		else
			// NB: Deleting a group also deletes the datasets underneath it, and
			// their ids in the cache must not be used anymore. Instead of finding
			// those, we clear the whole cache. Deleting groups is rare, and the
			// evicted datasets are just re-opened when needed.
			openDataSetCache.clear();
		writer.delete(hdf5Path);
	}

	/**
	 * Derive N5 {@code DatasetAttributes} from the HDF5 dataset information.
	 * <p>
	 * Always reports {@code RawCompression} because HDF5 is responsible for the
	 * de/compression when we read/write {@code DataBlock}s. The native
	 * compression is {@code UNKNOWN}.
	 *
	 * @return the dataset attributes, or {@code null} if {@code path} is not a dataset
	 */
	Hdf5DatasetAttributes getDatasetAttributes(final N5DirectoryPath path) {

		final String hdf5Path = hdf5Path(path);
		if (!reader.object().isDataSet(hdf5Path))
			return null;

		final HDF5DataSetInformation datasetInfo = reader.object().getDataSetInformation(hdf5Path);
		final long[] dimensions = reorder(datasetInfo.getDimensions());
		int[] blockSize = overrideBlockSize ? null : reorder(datasetInfo.tryGetChunkSizes());
		if (blockSize == null)
			blockSize = defaultBlockSize(dimensions);
		final DataType dataType = toDataType(datasetInfo.getTypeInformation());

		return new Hdf5DatasetAttributes(dimensions, blockSize, dataType, NativeCompression.UNKNOWN);
	}

	private int[] defaultBlockSize(final long[] dimensions) {

		final int[] blockSize = Arrays.copyOf(defaultBlockSize, dimensions.length);
		for (int i = 0; i < blockSize.length; ++i)
			if (blockSize[i] <= 0)
				blockSize[i] = (int) dimensions[i];
		return blockSize;
	}

	/**
	 * Create an HDF5 dataset at {@code path}, and parent groups as necessary.
	 * <p>
	 * An existing dataset at {@code path}, or a group without children, is
	 * deleted and replaced.
	 *
	 * @throws N5IOException
	 * 		if {@code path} is a group with children, or one of its parents is a
	 * 		dataset
	 * @throws IllegalArgumentException
	 * 		if the data type is not supported
	 */
	void createDataset(
			final N5DirectoryPath path,
			final Hdf5DatasetAttributes datasetAttributes) throws N5Exception {

		requireNoDatasetParent(path);

		final String hdf5Path = hdf5Path(path);

		// NB: A dataset cannot have children, so only a group without children can become a dataset.
		if (reader.isGroup(hdf5Path) && !reader.object().getGroupMembers(hdf5Path).isEmpty())
			throw new N5IOException("Can't make a dataset on a group with children: " + hdf5Path);

		final DataType dataType = datasetAttributes.getDataType();
		final HDF5IntStorageFeatures intCompression;
		final HDF5IntStorageFeatures uintCompression;
		final HDF5FloatStorageFeatures floatCompression;
		final HDF5GenericStorageFeatures stringCompression;
		// NB: UNKNOWN (e.g., attributes of another existing dataset) creates an uncompressed dataset
		if (datasetAttributes.getNativeCompression() != NativeCompression.DEFLATE) {
			floatCompression = HDF5FloatStorageFeatures.FLOAT_NO_COMPRESSION;
			intCompression = HDF5IntStorageFeatures.INT_NO_COMPRESSION;
			uintCompression = HDF5IntStorageFeatures.INT_NO_COMPRESSION_UNSIGNED;
			stringCompression = HDF5GenericStorageFeatures.GENERIC_NO_COMPRESSION;
		} else {
			floatCompression = HDF5FloatStorageFeatures.FLOAT_SHUFFLE_DEFLATE;
			intCompression = HDF5IntStorageFeatures.INT_AUTO_SCALING_DEFLATE;
			uintCompression = HDF5IntStorageFeatures.INT_AUTO_SCALING_DEFLATE_UNSIGNED;
			stringCompression = HDF5GenericStorageFeatures.GENERIC_DEFLATE;
		}

		final long[] hdf5Dimensions = reorder(datasetAttributes.getDimensions());
		final int[] hdf5BlockSize = reorder(datasetAttributes.getBlockSize());

		// NB: Choose how to create the dataset before deleting anything, so
		// that an unsupported data type throws before the existing dataset or
		// group is deleted.
		final Runnable create;
		switch (dataType) {
		case UINT8:
			create = () -> writer.uint8().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, uintCompression);
			break;
		case UINT16:
			create = () -> writer.uint16().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, uintCompression);
			break;
		case UINT32:
			create = () -> writer.uint32().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, uintCompression);
			break;
		case UINT64:
			create = () -> writer.uint64().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, uintCompression);
			break;
		case INT8:
			create = () -> writer.int8().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, intCompression);
			break;
		case INT16:
			create = () -> writer.int16().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, intCompression);
			break;
		case INT32:
			create = () -> writer.int32().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, intCompression);
			break;
		case INT64:
			create = () -> writer.int64().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, intCompression);
			break;
		case FLOAT32:
			create = () -> writer.float32().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, floatCompression);
			break;
		case FLOAT64:
			create = () -> writer.float64().createMDArray(hdf5Path, hdf5Dimensions, hdf5BlockSize, floatCompression);
			break;
		case STRING:
			create = () -> writer.string().createMDArrayVL(hdf5Path, hdf5Dimensions, hdf5BlockSize, stringCompression);
			break;
		default:
			throw new IllegalArgumentException("Unsupported data type: " + dataType);
		}

		delete(path);
		create.run();
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ Attributes                                                            │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Normalize an attribute key. The root is {@code "/"}, everything else has
	 * no leading {@code "/"}.
	 */
	private static String normalizeKey(final String key) {

		final String normalized = N5URI.normalizeAttributePath(key).replaceFirst("^/", "");
		return normalized.isEmpty() ? "/" : normalized;
	}

	/**
	 * The native HDF5 attribute name that {@code normalizedKey} denotes, or
	 * {@code null} if the attribute is in the json tree.
	 * <p>
	 * Only a single-component key can name a native attribute, under its
	 * unescaped name: {@code a\/b} names the HDF5 attribute {@code a/b}, while
	 * {@code a/b} is the path {@code a} -> {@code b} in the json tree. (See
	 * {@link #isAttributePath}.)
	 * <p>
	 * NB: The native attribute {@code N5_JSON_ROOT} holds the json tree. It is
	 * never a native name: an attribute named "N5_JSON_ROOT" is stored in the
	 * json tree, like a value without native HDF5 representation, so it can be
	 * set and read like any other attribute (but loses its HDF5 type).
	 */
	private static String nativeName(final String normalizedKey) {

		return isAttributePath(normalizedKey) || normalizedKey.equals(N5_JSON_ROOT_KEY)
				? null
				: unescapeAttributeName(normalizedKey);
	}

	/**
	 * The HDF5 attribute name denoted by the single-component attribute path
	 * {@code normalizedKey}: {@code a\/b} names the attribute {@code a/b}.
	 * <p>
	 * HDF5 attribute names are opaque strings, so {@code /} and {@code [} are
	 * legal in them and are unescaped here.
	 */
	private static String unescapeAttributeName(final String normalizedKey) {

		// NB: N5 attribute paths have no "\\" escape (yet), so a literal "\" passes through.
		return normalizedKey.replace("\\/", "/").replace("\\[", "[");
	}

	/**
	 * Read the attribute {@code key} of the group or dataset at {@code path},
	 * as {@code type}.
	 * <p>
	 * Native HDF5 attributes are read with their HDF5 type. Attributes that are
	 * not native HDF5 attributes are looked up in the {@code N5_JSON_ROOT} json
	 * tree. The key {@code "/"} returns all attributes (see {@link
	 * #getAttributes}).
	 *
	 * @return the attribute, or {@code null} if the path or attribute does not exist
	 */
	<T> T getAttribute(
			final N5DirectoryPath path,
			final String key,
			final Type type,
			final Gson gson) throws N5Exception {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			return null;

		final String normalizedKey = normalizeKey(key);
		if (normalizedKey.equals("/"))
			return parseJson(getAttributes(path, gson), type, gson);

		final String nativeName = nativeName(normalizedKey);
		if (nativeName != null && reader.object().hasAttribute(pathName, nativeName))
			return getNativeAttribute(pathName, nativeName, type, gson);
		else
			return getJsonAttribute(pathName, normalizedKey, type, gson);
	}

	/**
	 * All attributes of the group or dataset at {@code path}, as one {@code
	 * JsonObject}: the {@code N5_JSON_ROOT} json tree, and all native HDF5
	 * attributes, json-encoded. (A native attribute shadows a json attribute of
	 * the same name.)
	 *
	 * @return the attributes, or {@code null} if {@code path} does not exist
	 *
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute cannot be parsed, or is not a
	 * 		json object
	 */
	JsonObject getAttributes(final N5DirectoryPath path, final Gson gson) throws N5Exception {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			return null;

		final JsonObject jsonRoot = readJsonRoot(pathName);
		final JsonObject attributes = jsonRoot != null ? jsonRoot : new JsonObject();
		for (final String name : reader.object().getAttributeNames(pathName)) {
			if (name.equals(N5_JSON_ROOT_KEY))
				continue;
			final JsonElement value = getNativeAttribute(pathName, name, JsonElement.class, gson);
			if (value != null) // NB: null if the HDF5 type is not supported
				attributes.add(name, value);
		}
		return attributes;
	}

	/**
	 * Read the attribute {@code normalizedKey} of the group or dataset at {@code
	 * pathName} from the {@code N5_JSON_ROOT} json tree, as {@code type}.
	 *
	 * @return the attribute, or {@code null} if it does not exist
	 */
	private <T> T getJsonAttribute(
			final String pathName,
			final String normalizedKey,
			final Type type,
			final Gson gson) throws N5Exception {

		return parseJson(GsonUtils.getAttribute(readJsonRoot(pathName), normalizedKey), type, gson);
	}

	/**
	 * Read the json {@code attribute} as the requested {@code type}.
	 *
	 * @return the attribute, or {@code null} if {@code attribute} is {@code null}
	 *
	 * @throws N5ClassCastException
	 * 		if {@code attribute} cannot be read as {@code type}
	 */
	private static <T> T parseJson(final JsonElement attribute, final Type type, final Gson gson) {

		try {
			return GsonUtils.parseAttributeElement(attribute, gson, type);
		} catch (JsonParseException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}
	}

	/**
	 * Read the {@code N5_JSON_ROOT} json tree of the group or dataset at {@code
	 * pathName}, that is, all attributes that have no native HDF5
	 * representation.
	 *
	 * @return the json tree, or {@code null} if there is no {@code
	 * 		N5_JSON_ROOT} attribute
	 *
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute is empty, cannot be parsed as
	 * 		json, or is json but not an object
	 */
	private JsonObject readJsonRoot(final String pathName) throws N5JsonParseException {

		if (!reader.object().hasAttribute(pathName, N5_JSON_ROOT_KEY))
			return null;

		final String json = reader.string().getAttr(pathName, N5_JSON_ROOT_KEY);
		final Supplier<String> context = () -> N5_JSON_ROOT_KEY + " of " + pathName;
		// NB: Gson parses an empty document as JsonNull
		if (json.trim().isEmpty())
			throw new N5JsonParseException("Empty " + context.get());
		final JsonElement root;
		try {
			root = JsonParser.parseString(json);
		} catch (final JsonParseException e) {
			throw new N5JsonParseException("Cannot parse " + context.get(), e);
		}
		return GsonUtils.asJsonObject(root, context);
	}

	/**
	 * Read the native HDF5 attribute {@code name} of the group or dataset at
	 * {@code pathName}, as {@code type}. The attribute is read with its HDF5
	 * type and then converted to {@code type} (see {@link #coerceType}).
	 * <p>
	 * A string attribute is returned as is if {@code type} is a supertype of
	 * {@code String}. For any other {@code type}, it is parsed as json (see
	 * {@link #parseLegacyJson}).
	 * <p>
	 * The attribute must exist, that is, {@code
	 * reader.object().hasAttribute(pathName, name)}. (Otherwise, JHDF5
	 * throws {@code HDF5AttributeException}.)
	 *
	 * @return the attribute, or {@code null} if it has an HDF5 type that is
	 * 		not supported (see {@link #toAttributeClass})
	 *
	 * @throws N5ClassCastException
	 * 		if the attribute cannot be converted to {@code type}
	 */
	@SuppressWarnings("unchecked")
	private <T> T getNativeAttribute(
			final String pathName,
			final String name,
			final Type type,
			final Gson gson) throws N5Exception {

		final Object value = readNativeValue(pathName, name);
		if (value instanceof String) {
			final String string = (String) value;
			if (TypeToken.get(type).getRawType().isInstance(string)) {
				// the attribute already is what was requested (String, CharSequence, Object, ...)
				// NB: n5-hdf5 (2019-2022) wrote a null value as the string "null"
				// if the Gson was configured to serializeNulls.
				return (gson.serializeNulls() && string.equals("null")) ? null : (T) string;
			}
			return parseJson(parseLegacyJson(string), type, gson);
		}
		return value == null ? null : coerceType(value, type, gson);
	}

	/**
	 * Parse a native string attribute as json, or as a json string if it is not
	 * valid json.
	 * <p>
	 * NB: From 2019 to 2022, n5-hdf5 wrote attributes that have no native HDF5
	 * representation as native string attributes holding json (instead of into
	 * the {@code N5_JSON_ROOT} tree). Parsing strings as json keeps those files
	 * readable.
	 */
	private static JsonElement parseLegacyJson(final String string) {

		if (string.isEmpty())
			return new JsonPrimitive(string);
		try {
			return JsonParser.parseString(string);
		} catch (final JsonParseException e) {
			return new JsonPrimitive(string);
		}
	}

	/**
	 * Read the native HDF5 attribute {@code name} of the group or dataset at
	 * {@code pathName}, as the Java type given by {@link #toAttributeClass}.
	 *
	 * @return the attribute value, or {@code null} if its HDF5 type is not
	 * 		supported
	 */
	private Object readNativeValue(final String pathName, final String name) {

		final HDF5DataTypeInformation attributeInfo = reader.object().getAttributeInformation(pathName, name);
		final Class<?> clazz = toAttributeClass(attributeInfo);
		final boolean signed = attributeInfo.isSigned();
		if (clazz == long[].class)
			return (signed ? reader.int64() : reader.uint64()).getArrayAttr(pathName, name);
		else if (clazz == long[][].class)
			return (signed ? reader.int64() : reader.uint64()).getMatrixAttr(pathName, name);
		else if (clazz == int[].class)
			return (signed ? reader.int32() : reader.uint32()).getArrayAttr(pathName, name);
		else if (clazz == int[][].class)
			return (signed ? reader.int32() : reader.uint32()).getMatrixAttr(pathName, name);
		else if (clazz == short[].class)
			return (signed ? reader.int16() : reader.uint16()).getArrayAttr(pathName, name);
		else if (clazz == short[][].class)
			return (signed ? reader.int16() : reader.uint16()).getMatrixAttr(pathName, name);
		else if (clazz == byte[].class)
			return (signed ? reader.int8() : reader.uint8()).getArrayAttr(pathName, name);
		else if (clazz == byte[][].class)
			return (signed ? reader.int8() : reader.uint8()).getMatrixAttr(pathName, name);
		else if (clazz == double[].class)
			return reader.float64().getArrayAttr(pathName, name);
		else if (clazz == double[][].class)
			return reader.float64().getMatrixAttr(pathName, name);
		else if (clazz == float[].class)
			return reader.float32().getArrayAttr(pathName, name);
		else if (clazz == float[][].class)
			return reader.float32().getMatrixAttr(pathName, name);
		else if (clazz == String[].class)
			return reader.string().getArrayAttr(pathName, name);
		else if (clazz == long.class)
			return (signed ? reader.int64() : reader.uint64()).getAttr(pathName, name);
		else if (clazz == int.class)
			return (signed ? reader.int32() : reader.uint32()).getAttr(pathName, name);
		else if (clazz == short.class)
			return (signed ? reader.int16() : reader.uint16()).getAttr(pathName, name);
		else if (clazz == byte.class)
			return (signed ? reader.int8() : reader.uint8()).getAttr(pathName, name);
		else if (clazz == double.class)
			return reader.float64().getAttr(pathName, name);
		else if (clazz == float.class)
			return reader.float32().getAttr(pathName, name);
		else if (clazz == boolean.class)
			return reader.bool().getAttr(pathName, name);
		else if (clazz == String.class)
			return reader.string().getAttr(pathName, name);
		else
			return null;
	}

	/**
	 * The Java type of the attribute described by {@code attributeInfo}.
	 * <p>
	 * This is {@link HDF5DataTypeInformation#tryGetJavaType()}, except that JHDF5
	 * reports a one-element array attribute with its <em>scalar</em> type ({@code
	 * long} for a {@code long[]} of length 1, {@code String} for a {@code String[]}
	 * of length 1). Reading those as scalars fails, so array attributes always map
	 * to the corresponding array class. (Rank-2 attributes already report their
	 * matrix type, whatever their extents.)
	 * <p>
	 * NB: Attributes of other HDF5 types (e.g., compound, enum, or opaque types,
	 * as written by other tools) are not supported, and {@code null} is
	 * returned. Such attributes are treated as absent: {@code getAttribute}
	 * returns {@code null}, and {@code getAttributes} and {@code listAttributes}
	 * leave them out. So a single unsupported attribute does not make all
	 * attributes of a group or dataset unreadable.
	 *
	 * @return the Java type, or {@code null} if the HDF5 type is not supported
	 */
	private static Class<?> toAttributeClass(final HDF5DataTypeInformation attributeInfo) {

		Class<?> javaType = attributeInfo.tryGetJavaType();
		if (attributeInfo.isArrayType() && javaType != null && !javaType.isArray())
			javaType = Array.newInstance(javaType, 0).getClass();
		return SUPPORTED_ATTRIBUTE_CLASSES.contains(javaType) ? javaType : null;
	}

	/**
	 * The Java types of native attributes that {@link #readNativeValue} can read.
	 */
	private static final Set<Class<?>> SUPPORTED_ATTRIBUTE_CLASSES = new HashSet<>(Arrays.asList(
			boolean.class, byte.class, short.class, int.class, long.class, float.class, double.class, String.class,
			byte[].class, short[].class, int[].class, long[].class, float[].class, double[].class, String[].class,
			byte[][].class, short[][].class, int[][].class, long[][].class, float[][].class, double[][].class));

	/**
	 * Coerce {@code value} to the requested {@code type}.
	 * <p>
	 * A value that already is of the requested type is returned as is, everything
	 * else is serialized to json and read back as {@code type}.
	 * <p>
	 * This is used to match behaviour of N5 and Zarr containers: {@link
	 * #getAttribute} should return native HDF5 attributes as the type that was
	 * requested (not the type they actually have).
	 *
	 * @throws N5ClassCastException
	 * 		if {@code value} cannot be read as {@code type}
	 */
	@SuppressWarnings("unchecked")
	private static <T> T coerceType(final Object value, final Type type, final Gson gson) {

		if (TypeToken.get(type).getRawType().isInstance(value))
			return (T)value;

		// NB: It is tempting to inline parseJson() below and replace all of its
		// usages with calls to coerceType().
		// However, this doesn't work, because of the above short-circuiting:
		// Requesting a JsonNull value as type Object.class would just return
		// the JsonNull (because Object.class.isInstance(jsonElement)==true)
		// while parseJson correctly returns null.

		return parseJson(gson.toJsonTree(value), type, gson);
	}

	/**
	 * List the attributes of the group or dataset at {@code path} and their
	 * classes, from the HDF5 attribute types.
	 * <p>
	 * String attributes will be parsed as JSON and classified as
	 * 1) An Object[] if it is a JsonArray
	 * 2) A  String   if it is a JsonPrimitive
	 * 3) An Object   if it is a JsonObject
	 */
	Map<String, Class<?>> listAttributes(final N5DirectoryPath path) throws N5Exception {

		final String pathName = hdf5Path(path);
		final HashMap<String, Class<?>> attributes = new HashMap<>();
		if (!reader.exists(pathName))
			return attributes;

		/* Add the top level elements of the json tree */
		final JsonObject jsonRoot = readJsonRoot(pathName);
		if (jsonRoot != null) {
			for (final Map.Entry<String, JsonElement> entry : jsonRoot.entrySet()) {
				final JsonElement rootElement = entry.getValue();
				final Class<?> rootClass;
				if (rootElement.isJsonArray()) {
					rootClass = Object[].class;
				} else if (!rootElement.isJsonPrimitive()) {
					rootClass = Object.class;
				} else {
					rootClass = GsonUtils.classForJsonPrimitive(rootElement.getAsJsonPrimitive());
				}
				attributes.put(entry.getKey(), rootClass);
			}
		}

		for (final String name : reader.object().getAttributeNames(pathName)) {
			if (name.equals(N5_JSON_ROOT_KEY))
				continue;
			Class<?> clazz = toAttributeClass(reader.object().getAttributeInformation(pathName, name));
			if (clazz == null) // NB: the HDF5 type is not supported
				continue;
			if (clazz == String.class) {
				//Attempt to parse the JSON
				try {
					final JsonElement element = JsonParser.parseString(reader.string().getAttr(pathName, name));
					if (element.isJsonArray())
						clazz = Object[].class;
					else if (!element.isJsonPrimitive())
						clazz = Object.class;
					//A plain String is a JSON primitive
				} catch (JsonSyntaxException e) {
					//parsing fail, assume String.class
				}
			}
			attributes.put(name, clazz);
		}
		return attributes;
	}

	/**
	 * Set the attribute {@code key} of the group or dataset at {@code path}.
	 * Equivalent to {@link #setAttributes} with a single-entry map.
	 *
	 * @throws N5IOException
	 * 		if {@code path} is not a group or dataset
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute cannot be parsed, or is not a
	 * 		json object (nothing is written)
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., {@code key} "/" with a value that does not serialize
	 * 		to a json object, or "[0]"). Nothing is written.
	 */
	void setAttribute(
			final N5DirectoryPath path,
			final String key,
			final Object attribute,
			final Gson gson) throws N5Exception {

		setAttributes(path, Collections.singletonMap(key, attribute), gson);
	}

	/**
	 * Set the attributes of the group or dataset at {@code path}. Entries are
	 * applied in the map's iteration order.
	 * <p>
	 * Primitives, Strings, and 1D/2D arrays of those are written as native HDF5
	 * attributes. Everything else, as well as attribute <em>paths</em> and the
	 * key {@code "/"}, goes into the {@code N5_JSON_ROOT} json tree. Setting
	 * {@code "/"} replaces all existing attributes. (See {@link #nativeName}.)
	 * <p>
	 * Every top-level attribute name is stored in exactly one place, either as
	 * a native attribute or as a top-level key of the json tree. So setting
	 * {@code "a"} natively removes {@code "a"} from the json tree, and setting
	 * the path {@code "a/b"} replaces a native attribute {@code "a"} (as in N5,
	 * where it replaces a non-object {@code "a"}).
	 * <p>
	 * All entries are applied in memory first, and then written: the json tree
	 * once, and the native attributes. A {@code null} or empty map changes
	 * nothing (but {@code path} must still be a group or dataset).
	 *
	 * @throws N5IOException
	 * 		if {@code path} is not a group or dataset
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute cannot be parsed, or is not a
	 * 		json object (nothing is written)
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., key "/" with a value that does not serialize to a json
	 * 		object, or "[0]"). Nothing is written.
	 */
	void setAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes,
			final Gson gson) throws N5Exception {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			throw new N5IOException("Not a group or dataset: " + pathName);

		if (attributes == null || attributes.isEmpty())
			return;

		// NB: Read the json tree before changing anything, so that a malformed
		// N5_JSON_ROOT throws before anything is written.
		JsonElement jsonRoot = readJsonRoot(pathName);

		// NB: Apply all entries in memory first, so that an invalid key or value
		// throws before anything is changed.
		boolean jsonChanged = false;
		boolean deleteAll = false;
		final Set<String> nativeDeletes = new HashSet<>();
		final Map<String, Runnable> nativeWrites = new LinkedHashMap<>();
		for (final Map.Entry<String, ?> entry : attributes.entrySet()) {

			final String normalizedKey = normalizeKey(entry.getKey());
			final String nativeName = nativeName(normalizedKey);

			if (nativeName != null) {
				final Runnable write = nativeWriter(pathName, nativeName, entry.getValue());
				if (write != null) {
					nativeWrites.put(nativeName, write);
					if (jsonRoot != null && !jsonRoot.isJsonObject()) {
						// NB: as in N5, setting a key on a non-object replaces it with an object
						jsonRoot = new JsonObject();
						jsonChanged = true;
					} else if (jsonRoot != null && jsonRoot.getAsJsonObject().remove(nativeName) != null) {
						// NB: remove a json attribute of the same name
						jsonChanged = true;
					}
					continue;
				}
			}

			jsonRoot = GsonUtils.insertAttribute(jsonRoot, normalizedKey, entry.getValue(), gson);
			jsonChanged = true;
			if (normalizedKey.equals("/")) {
				// Replace all existing attributes
				deleteAll = true;
				nativeDeletes.clear();
				nativeWrites.clear();
			} else {
				// NB: A json attribute "a/b" (or "a") replaces a native attribute "a"
				final String topLevelName = nativeName(normalizedKey.split("(?<!\\\\)/")[0]);
				if (topLevelName != null) {
					nativeWrites.remove(topLevelName);
					nativeDeletes.add(topLevelName);
				}
			}
		}

		if (jsonRoot != null && !jsonRoot.isJsonObject())
			throw new IllegalArgumentException(
					"Attributes must be a JSON object, but setting " + attributes.keySet() + " would replace them with a non-object");

		if (deleteAll)
			deleteAllAttributes(pathName);
		for (final String name : nativeDeletes)
			if (writer.object().hasAttribute(pathName, name))
				writer.object().deleteAttribute(pathName, name);
		nativeWrites.forEach((name, write) -> {
			// Delete the existing attribute first because it may have a different type
			if (writer.object().hasAttribute(pathName, name))
				writer.object().deleteAttribute(pathName, name);
			write.run();
		});
		if (jsonChanged)
			writeJsonRoot(pathName, jsonRoot, gson);
	}

	/**
	 * Whether {@code normalizedKey} is an attribute <em>path</em> rather than
	 * the name of a single attribute.
	 * <p>
	 * NB: The root key "/" (full attribute tree) counts as a path, too.
	 *
	 * @param normalizedKey
	 * 		attribute key with escaped special characters (unescaped "/", "["
	 * 		indicate that the key is a path/contains an array index)
	 */
	private static boolean isAttributePath(final String normalizedKey) {

		// The split is escape-aware, so "a\/b" is one component (the
		// name "a/b") while "a/b" is two. A single component that
		// is an array index ("[0]") indexes the root, and the root key
		// "/" is the whole document, so both are paths as well.
		return normalizedKey.equals("/")
				|| normalizedKey.split("(?<!\\\\)/").length > 1
				|| N5URI.ARRAY_INDEX.matcher(normalizedKey).matches();
	}

	/**
	 * How to write {@code attribute} as a native HDF5 attribute named {@code
	 * nativeName} on the group or dataset at {@code objectPath}, if its Java
	 * type has a native HDF5 representation. (Nothing is written until the
	 * returned {@code Runnable} is run.)
	 * <p>
	 * {@code nativeName} is the literal HDF5 attribute name, not the escaped N5
	 * spelling (see {@link #nativeName}).
	 *
	 * @return a {@code Runnable} that writes the attribute, or {@code null} if
	 * 		{@code attribute} has no native HDF5 representation
	 */
	private Runnable nativeWriter(final String objectPath, final String nativeName, final Object attribute) {

		if (attribute instanceof Boolean)
			return () -> writer.bool().setAttr(objectPath, nativeName, (Boolean) attribute);
		else if (attribute instanceof Byte)
			return () -> writer.int8().setAttr(objectPath, nativeName, (Byte) attribute);
		else if (attribute instanceof Short)
			return () -> writer.int16().setAttr(objectPath, nativeName, (Short) attribute);
		else if (attribute instanceof Integer)
			return () -> writer.int32().setAttr(objectPath, nativeName, (Integer) attribute);
		else if (attribute instanceof Long)
			return () -> writer.int64().setAttr(objectPath, nativeName, (Long) attribute);
		else if (attribute instanceof Float)
			return () -> writer.float32().setAttr(objectPath, nativeName, (Float) attribute);
		else if (attribute instanceof Double)
			return () -> writer.float64().setAttr(objectPath, nativeName, (Double) attribute);
		else if (attribute instanceof String)
			return () -> writer.string().setAttr(objectPath, nativeName, (String) attribute);
		else if (attribute instanceof byte[])
			return () -> writer.int8().setArrayAttr(objectPath, nativeName, (byte[]) attribute);
		else if (attribute instanceof byte[][])
			return () -> writer.int8().setMatrixAttr(objectPath, nativeName, (byte[][]) attribute);
		else if (attribute instanceof short[])
			return () -> writer.int16().setArrayAttr(objectPath, nativeName, (short[]) attribute);
		else if (attribute instanceof short[][])
			return () -> writer.int16().setMatrixAttr(objectPath, nativeName, (short[][]) attribute);
		else if (attribute instanceof int[])
			return () -> writer.int32().setArrayAttr(objectPath, nativeName, (int[]) attribute);
		else if (attribute instanceof int[][])
			return () -> writer.int32().setMatrixAttr(objectPath, nativeName, (int[][]) attribute);
		else if (attribute instanceof long[])
			return () -> writer.int64().setArrayAttr(objectPath, nativeName, (long[]) attribute);
		else if (attribute instanceof long[][])
			return () -> writer.int64().setMatrixAttr(objectPath, nativeName, (long[][]) attribute);
		else if (attribute instanceof float[])
			return () -> writer.float32().setArrayAttr(objectPath, nativeName, (float[]) attribute);
		else if (attribute instanceof float[][])
			return () -> writer.float32().setMatrixAttr(objectPath, nativeName, (float[][]) attribute);
		else if (attribute instanceof double[])
			return () -> writer.float64().setArrayAttr(objectPath, nativeName, (double[]) attribute);
		else if (attribute instanceof double[][])
			return () -> writer.float64().setMatrixAttr(objectPath, nativeName, (double[][]) attribute);
		else if (attribute instanceof String[])
			return () -> writer.string().setArrayAttr(objectPath, nativeName, (String[]) attribute);
		else
			return null;
	}

	/**
	 * Write {@code jsonRoot} as the {@code N5_JSON_ROOT} json tree of the group
	 * or dataset at {@code pathName}.
	 */
	private void writeJsonRoot(final String pathName, final JsonElement jsonRoot, final Gson gson) {

		writer.string().setAttr(pathName, N5_JSON_ROOT_KEY, gson.toJson(jsonRoot));
	}

	/**
	 * Remove the attribute {@code key} of the group or dataset at {@code path}.
	 * <p>
	 * The key {@code "/"} removes all attributes.
	 *
	 * @return {@code true} if an attribute was removed
	 *
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute cannot be parsed, or is not a
	 * 		json object (nothing is removed)
	 */
	boolean removeAttribute(final N5DirectoryPath path, final String key, final Gson gson) throws N5Exception {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			return false;

		final String normalizedKey = normalizeKey(key);
		final JsonObject jsonRoot = readJsonRoot(pathName);

		if (normalizedKey.equals("/")) {
			if (getAttributes(path, gson).isEmpty())
				return false;
			deleteAllAttributes(pathName);
			return true;
		}

		// NB: setAttribute keeps every top-level name in one place, so a native
		// attribute does not have to be removed from the json tree, too.
		final String nativeName = nativeName(normalizedKey);
		if (nativeName != null && reader.object().hasAttribute(pathName, nativeName)) {
			writer.object().deleteAttribute(pathName, nativeName);
			return true;
		}

		if (jsonRoot != null && GsonUtils.removeAttribute(jsonRoot, normalizedKey) != null) {
			writeJsonRoot(pathName, jsonRoot, gson);
			return true;
		}
		return false;
	}

	/**
	 * Remove the attribute {@code key} of the group or dataset at {@code path},
	 * if it is of type {@code T}, and return it.
	 * <p>
	 * If the attribute exists, but cannot be read as {@code T}, it is not
	 * removed, and {@code N5ClassCastException} is thrown. A json {@code null}
	 * is a valid value of any {@code T} (see {@code
	 * GsonUtils.parseAttributeElement}): it is removed, and returned as {@code
	 * null} (or {@code JsonNull} for {@code JsonElement}). The key {@code "/"}
	 * removes all attributes, if they can be read as {@code T}.
	 *
	 * @return the removed attribute, or {@code null} if nothing was removed
	 *
	 * @throws N5JsonParseException
	 * 		if the {@code N5_JSON_ROOT} attribute cannot be parsed, or is not a
	 * 		json object (nothing is removed)
	 * @throws N5ClassCastException
	 * 		if the attribute exists, but cannot be read as {@code T} (it is not
	 * 		removed)
	 */
	<T> T removeAttribute(final N5DirectoryPath path, final String key, final Class<T> cls, final Gson gson) throws N5Exception {

		final String pathName = hdf5Path(path);
		if (!reader.exists(pathName))
			return null;

		final String normalizedKey = normalizeKey(key);
		final JsonObject jsonRoot = readJsonRoot(pathName);

		if (normalizedKey.equals("/")) {
			final JsonObject attributes = getAttributes(path, gson);
			if (attributes.isEmpty())
				return null;
			final T removed = parseJson(attributes, cls, gson);
			deleteAllAttributes(pathName);
			return removed;
		}

		final String nativeName = nativeName(normalizedKey);
		if (nativeName != null && reader.object().hasAttribute(pathName, nativeName)) {
			final T removed = getNativeAttribute(pathName, nativeName, cls, gson);
			if (removed != null) // NB: null if the HDF5 type is not supported
				writer.object().deleteAttribute(pathName, nativeName);
			return removed;
		}

		if (jsonRoot == null)
			return null;
		final JsonElement element = GsonUtils.getAttribute(jsonRoot, normalizedKey);
		if (element == null)
			return null;
		final T removed = parseJson(element, cls, gson);
		GsonUtils.removeAttribute(jsonRoot, normalizedKey);
		writeJsonRoot(pathName, jsonRoot, gson);
		return removed;
	}

	/**
	 * Delete all attributes of the group or dataset at {@code pathName}: the
	 * native attributes and the {@code N5_JSON_ROOT} json tree. (JHDF5's
	 * internal attributes are kept.)
	 */
	private void deleteAllAttributes(final String pathName) {

		// NB: getAttributeNames leaves out JHDF5's internal attributes
		for (final String name : reader.object().getAttributeNames(pathName))
			writer.object().deleteAttribute(pathName, name);
	}
}
