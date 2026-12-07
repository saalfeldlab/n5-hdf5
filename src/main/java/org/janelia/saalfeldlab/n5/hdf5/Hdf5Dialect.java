package org.janelia.saalfeldlab.n5.hdf5;

import com.google.gson.Gson;
import com.google.gson.JsonObject;

import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.CompressionAdapter;
import org.janelia.saalfeldlab.n5.ContainerDialect;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.HierarchyStore;
import org.janelia.saalfeldlab.n5.N5Dialect;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;

import java.lang.reflect.Type;
import java.util.Map;

import static org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;

/**
 * {@code ContainerDialect} for HDF5 files.
 * <ul>
 * <li>Groups and datasets are HDF5 groups and datasets. A dataset is not a
 * group, and cannot have children.</li>
 * <li>Attributes are native HDF5 attributes, with structured values stored as
 * json in a single {@code N5_JSON_ROOT} string attribute.</li>
 * <li>The mandatory dataset attributes are <em>derived</em> from the HDF5
 * dataset, not stored: datasets cannot be reshaped, and compression is always
 * reported as raw. They are not visible as attributes: an attribute named,
 * e.g., "dimensions" is an ordinary attribute.</li>
 * </ul>
 * This dialect works on an {@link Hdf5Container}, not through {@link
 * HierarchyStore#readAttributesJson}, so that HDF5 types survive: an {@code
 * int32} attribute reads back as an {@code int}, not as a json number. (The
 * {@link #getHierarchyStore() HierarchyStore} is an N5-shaped view of the
 * container, for {@code N5Dialect}.)
 * <p>
 * Failures that the contract specifies (e.g., writing attributes of a path that
 * is not a group or dataset, or creating a group or dataset underneath a
 * dataset) are detected by explicit checks and reported as {@code
 * N5IOException}. Unexpected failures of the HDF5 library (e.g., a corrupt
 * file) are not wrapped, and surface as JHDF5's unchecked {@code
 * HDF5Exception}. An {@code N5_JSON_ROOT} attribute that cannot be parsed, or
 * is not a json object, is an {@code N5JsonParseException}.
 */
public class Hdf5Dialect implements ContainerDialect {

	private final Hdf5HierarchyStore store;

	private final Hdf5Container container;

	private final Gson gson;

	Hdf5Dialect(final Hdf5HierarchyStore store, final Gson gson) {

		this.store = store;
		this.container = store.container();
		this.gson = gson;
	}

	/**
	 * NB: The returned {@code HierarchyStore} is a read-only, N5-shaped view of
	 * the HDF5 file (see {@link Hdf5HierarchyStore}), for {@code N5Dialect}.
	 * Its write methods throw {@code UnsupportedOperationException}. This
	 * dialect does not use it, but the {@link Hdf5Container} underneath.
	 */
	@Override
	public HierarchyStore getHierarchyStore() {

		return store;
	}

	@Override
	public Gson getGson() {

		return gson;
	}

	/**
	 * {@inheritDoc}
	 * <p>
	 * If the passed {@code store} is not a {@link Hdf5HierarchyStore} a {@link
	 * N5Dialect} is returned as a fall-back. (This is intended to work with
	 * n5-universe's {@code TranslatedN5Reader} which wraps the delegate store,
	 * losing access to the {@code Hdf5Container} in the process.)
	 * <p>
	 * NB: The fall-back does <em>not</em> keep the {@code Gson} of this dialect
	 * as-is. This dialect derives {@code DatasetAttributes} directly from the
	 * HDF5 dataset, so its {@code Gson} carries no n5 type adapters.
	 * A {@code N5Dialect} does deserialize them ({@code gson.fromJson(...,
	 * DatasetAttributes.class)}), and without the adapters Gson falls back to
	 * reflection.
	 */
	@Override
	public ContainerDialect withStore(final HierarchyStore store) {

		return store instanceof Hdf5HierarchyStore
				? new Hdf5Dialect((Hdf5HierarchyStore)store, gson)
				: new N5Dialect(store, withN5TypeAdapters(gson));
	}

	@Override
	public ContainerDialect withGson(final Gson gson) {

		return new Hdf5Dialect(store, gson);
	}

	private static Gson withN5TypeAdapters(final Gson gson) {

		return gson.newBuilder()
				.registerTypeAdapter(DataType.class, new DataType.JsonAdapter())
				.registerTypeHierarchyAdapter(Compression.class, CompressionAdapter.getJsonAdapter())
				.registerTypeHierarchyAdapter(DatasetAttributes.class, DatasetAttributes.getJsonAdapter())
				.create();
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ READ:                                                                 │
	// └───────────────────────────────────────────────────────────────────────┘

	@Override
	public <T> T getAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Type type) throws N5IOException, N5JsonParseException, N5ClassCastException {

		return container.getAttribute(path, attributePath, type, gson);
	}

	@Override
	public JsonObject getAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return container.getAttributes(path, gson);
	}

	@Override
	public DatasetAttributes getDatasetAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return container.getDatasetAttributes(path);
	}

	@Override
	public boolean datasetExists(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return container.isDataset(path);
	}

	@Override
	public boolean groupExists(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return container.isGroup(path);
	}

	@Override
	public String[] list(final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return container.list(path);
	}

	/**
	 * {@inheritDoc}
	 * <p>
	 * NB: For native attributes, classes reflect the actual HDF5 types, not
	 * those inferred from a json representation. An {@code int32} attribute is
	 * reported as {@code int.class}, where the json view would say {@code
	 * long.class}.
	 */
	@Override
	public Map<String, Class<?>> listAttributes(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return container.listAttributes(path);
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ WRITE:                                                                │
	// └───────────────────────────────────────────────────────────────────────┘

	@Override
	public <T> void setAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final T attribute) throws N5IOException, N5JsonParseException {

		container.setAttribute(path, attributePath, attribute, gson);
	}

	@Override
	public void setAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes) throws N5IOException, N5JsonParseException {

		container.setAttributes(path, attributes, gson);
	}

	@Override
	public boolean removeAttribute(
			final N5DirectoryPath path,
			final String attributePath) throws N5IOException, N5JsonParseException {

		return container.removeAttribute(path, attributePath, gson);
	}

	@Override
	public <T> T removeAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Class<T> clazz) throws N5IOException, N5JsonParseException, N5ClassCastException {

		return container.removeAttribute(path, attributePath, clazz, gson);
	}

	@Override
	public void setDatasetAttributes(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException {

		throw new UnsupportedOperationException("HDF5 datasets cannot be reshaped.");
	}

	@Override
	public void createGroup(final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		container.createGroup(path);
	}

	/**
	 * {@inheritDoc}
	 * <p>
	 * NB: An existing dataset at {@code path}, or a group without children, is
	 * deleted and replaced by a new dataset. Its attributes are lost, and so is
	 * the data of an existing dataset. A group with children throws.
	 */
	@Override
	public void createDataset(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException {

		if (!(attributes instanceof Hdf5DatasetAttributes))
			throw new IllegalArgumentException("Expected " + Hdf5DatasetAttributes.class.getSimpleName() + ", but got "
					+ (attributes == null ? null : attributes.getClass().getName()));
		container.createDataset(path, (Hdf5DatasetAttributes) attributes);
	}

	/**
	 * {@inheritDoc}
	 * <p>
	 * NB: Removing the root closes and deletes the HDF5 file. The {@code
	 * N5HDF5Writer} cannot be used afterwards.
	 */
	@Override
	public boolean remove(final N5DirectoryPath path) throws N5IOException {

		// NB: An exception would have been thrown if anything had failed midway
		container.delete(path);
		return true;
	}
}
