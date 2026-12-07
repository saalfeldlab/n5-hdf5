package org.janelia.saalfeldlab.n5.hdf5;

import org.janelia.saalfeldlab.n5.Compression;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.RawCompression;

/**
 * {@code DatasetAttributes} of an HDF5 dataset.
 * <p>
 * HDF5 compresses the chunks itself, so the N5 compression ({@link
 * #getCompression()}) is always {@code RawCompression}. The compression that
 * HDF5 applies when the dataset is created is kept separately ({@link
 * #getNativeCompression()}). It is derived from the compression of the {@code
 * DatasetAttributes} that are converted to {@code Hdf5DatasetAttributes} (see
 * {@code N5HDF5Reader.getConvertedDatasetAttributes}), and is {@code UNKNOWN}
 * for the dataset attributes of an existing dataset.
 */
public final class Hdf5DatasetAttributes extends DatasetAttributes {

	/**
	 * The compression that HDF5 applies to a dataset.
	 * <p>
	 * NB: Package-private, so that it can be changed or extended later.
	 */
	enum NativeCompression {

		/** no compression */
		NONE,

		/** deflate (gzip) */
		DEFLATE,

		/** not known (e.g., for the dataset attributes of an existing dataset) */
		UNKNOWN;

		/**
		 * The native compression to use for the N5 {@code compression}: {@code
		 * NONE} for {@code RawCompression} (or {@code null}), {@code DEFLATE}
		 * for anything else.
		 */
		static NativeCompression of(final Compression compression) {

			return compression == null || compression instanceof RawCompression ? NONE : DEFLATE;
		}
	}

	private final NativeCompression nativeCompression;

	Hdf5DatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DataType dataType,
			final NativeCompression nativeCompression) {

		super(dimensions, blockSize, dataType, new RawCompression());
		this.nativeCompression = nativeCompression;
	}

	/**
	 * Convert {@code attributes} to {@code Hdf5DatasetAttributes}. The
	 * dimensions, block size, and data type are kept, the compression becomes
	 * the native compression. ({@code Hdf5DatasetAttributes} are returned as
	 * is.)
	 */
	static Hdf5DatasetAttributes of(final DatasetAttributes attributes) {

		if (attributes == null || attributes instanceof Hdf5DatasetAttributes)
			return (Hdf5DatasetAttributes) attributes;

		return new Hdf5DatasetAttributes(
				attributes.getDimensions(),
				attributes.getBlockSize(),
				attributes.getDataType(),
				NativeCompression.of(attributes.getCompression()));
	}

	NativeCompression getNativeCompression() {

		return nativeCompression;
	}

	@Override
	public Hdf5DatasetAttributes withDimensions(final long[] dimensions) {

		if (dimensions.length != getNumDimensions())
			throw new IllegalArgumentException("Expected " + getNumDimensions() + " dimensions, but got " + dimensions.length);
		return new Hdf5DatasetAttributes(dimensions.clone(), getBlockSize(), getDataType(), nativeCompression);
	}
}
