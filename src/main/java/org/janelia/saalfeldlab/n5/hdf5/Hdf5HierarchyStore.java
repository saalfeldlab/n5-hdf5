package org.janelia.saalfeldlab.n5.hdf5;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.HierarchyStore;
import org.janelia.saalfeldlab.n5.N5KeyValueReader;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;

import static org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import static org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;

/**
 * A read-only, N5-shaped {@code HierarchyStore} view of an {@link
 * Hdf5Container}, intended for reading with {@code N5Dialect} (e.g., in
 * n5-universe's {@code TranslatedN5Reader}).
 * <ul>
 * <li>Every group and dataset is a directory. (In N5 a dataset is a group; in
 * HDF5 it is not. A dataset has no children and lists as empty.)</li>
 * <li>Every group and dataset has a <em>virtual</em> "attributes.json": its
 * attributes ({@link Hdf5Container#getAttributes}), plus, for a dataset, the
 * N5 dataset attributes (dimensions, blockSize, dataType, compression) derived
 * from the HDF5 dataset. The dataset attributes shadow attributes of the same
 * name.</li>
 * </ul>
 * The view is lossy: a json number loses the exact HDF5 type. {@link
 * Hdf5Dialect} therefore uses the {@code Hdf5Container} directly, not this
 * view.
 * <p>
 * The write methods throw {@code UnsupportedOperationException}: HDF5 datasets
 * cannot be created through {@code HierarchyStore} (they are not directories
 * with attributes), and writing attributes through json would retype them.
 */
class Hdf5HierarchyStore implements HierarchyStore {

	private final Hdf5Container container;

	Hdf5HierarchyStore(final Hdf5Container container) {

		this.container = container;
	}

	Hdf5Container container() {

		return container;
	}

	@Override
	public boolean isDirectory(final N5DirectoryPath path) {

		return container.exists(path);
	}

	@Override
	public String[] listDirectories(final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return container.list(path);
	}

	/**
	 * {@inheritDoc}
	 * <p>
	 * NB: There is only one (virtual) "attributes.json" file per group or
	 * dataset. Other {@code filename}s return {@code null}.
	 */
	@Override
	public JsonElement readAttributesJson(
			final N5DirectoryPath parent,
			final String filename,
			final Gson gson) throws N5IOException {

		if (!N5KeyValueReader.ATTRIBUTES_JSON.equals(filename))
			return null;

		final JsonObject attributes = container.getAttributes(parent, gson);
		if (attributes == null)
			return null;

		final DatasetAttributes datasetAttributes = container.getDatasetAttributes(parent);
		if (datasetAttributes != null) {
			attributes.add(DatasetAttributes.DIMENSIONS_KEY, gson.toJsonTree(datasetAttributes.getDimensions()));
			attributes.add(DatasetAttributes.BLOCK_SIZE_KEY, gson.toJsonTree(datasetAttributes.getBlockSize()));
			attributes.add(DatasetAttributes.DATA_TYPE_KEY, gson.toJsonTree(datasetAttributes.getDataType()));
			attributes.add(DatasetAttributes.COMPRESSION_KEY, gson.toJsonTree(datasetAttributes.getCompression()));
		}
		return attributes;
	}

	@Override
	public void createDirectories(final N5DirectoryPath path) {
		throw new UnsupportedOperationException("This HierarchyStore is a read-only view");
	}

	@Override
	public void removeDirectory(final N5DirectoryPath path) {
		throw new UnsupportedOperationException("This HierarchyStore is a read-only view");
	}

	@Override
	public void writeAttributesJson(final N5DirectoryPath parent, final String filename, final JsonElement attributes, final Gson gson) {
		throw new UnsupportedOperationException("This HierarchyStore is a read-only view");
	}

	@Override
	public void removeAttributesJson(final N5DirectoryPath parent, final String filename) {
		throw new UnsupportedOperationException("This HierarchyStore is a read-only view");
	}
}
