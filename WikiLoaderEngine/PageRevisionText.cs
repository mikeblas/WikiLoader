namespace WikiLoaderEngine
{
    using Microsoft.Data.SqlClient;

    /// <summary>
    /// Represents a row in the PageRevisionText table, which carries a single revision of the text of a page.
    /// Depending on the CompressionTypeID, the Payload may be compressed or uncompressed. The UncompressedSizeChars property indicates the size of the uncompressed text in characters.
    /// The BasePageRevisionID property indicates the PageRevisionID of the revision that this revision is based on, if any. If the revision is a full text revision, BasePageRevisionID will be null.
    /// Otherwise, if the revision is a delta, BasePageRevisionID will point to the PageRevisionID of the revision that this revision is based on -- that is, the dictionary of the diff.
    /// ContentHash is a SHA256 hash of the uncompressed text, which can be used to verify that the text has not been corrupted or tampered with and correctly restored from the diff chain.
    /// </summary>
    public class PageRevisionText
    {
        public int NamespaceID { get; set; }

        public long PageID { get; set; }

        public long PageRevisionID { get; set; }

        public byte[] ContentHash { get; set; }

        public int CompressionTypeID { get; set; }

        public long? BasePageRevisionID { get; set; }

        public int UncompressedSizeChars { get; set; }

        public byte[] Payload { get; set; }

        public long RunID { get; set; }

        public static PageRevisionText FromReader(SqlDataReader reader)
        {
            PageRevisionText prt = new ();
            prt.RunID = reader.GetInt64(reader.GetOrdinal("RunID"));
            prt.NamespaceID = reader.GetInt32(reader.GetOrdinal("NamespaceID"));
            prt.PageID = reader.GetInt64(reader.GetOrdinal("PageID"));
            prt.PageRevisionID = reader.GetInt64(reader.GetOrdinal("PageRevisionID"));
            prt.ContentHash = (byte[])reader["ContentHash"];
            prt.CompressionTypeID = reader.GetInt32(reader.GetOrdinal("CompressionTypeID"));
            prt.BasePageRevisionID = reader.IsDBNull(reader.GetOrdinal("BasePageRevisionID")) ? null : reader.GetInt64(reader.GetOrdinal("BasePageRevisionID"));
            prt.Payload = (byte[])reader["Payload"];
            prt.UncompressedSizeChars = reader.GetInt32(reader.GetOrdinal("UncompressedSizeChars"));
            return prt;
        }

        /// <summary>
        /// Insert this PageRevisionText object into the database.
        /// </summary>
        /// <param name="conn">SqlConnection to use for the insertion.</param>
        /// <param name="trans">Optional SqlTransaction to use.</param>
        /// <exception cref="Exception">Throws a wrapped SqlException if something goes wrong.</exception>
        public void Insert(SqlConnection conn, SqlTransaction? trans = null)
        {
            using SqlCommand insertStatement = new(
                """
                INSERT INTO [PageRevisionText] (NamespaceID, PageID, PageRevisionID, Payload, CompressionTypeID, UncompressedSizeChars, BasePageRevisionID, ContentHash, RunID)
                     VALUES (@NamespaceID, @PageID, @PageRevisionID, @Payload, @CompressionTypeID, @UncompressedSizeChars, @BasePageRevisionID, @ContentHash, @RunID)
                """, conn);

            if (trans != null)
            {
                insertStatement.Transaction = trans;
            }

            insertStatement.Parameters.AddWithValue("@RunID", this.RunID);
            insertStatement.Parameters.AddWithValue("@NamespaceID", this.NamespaceID);
            insertStatement.Parameters.AddWithValue("@PageID", this.PageID);
            insertStatement.Parameters.AddWithValue("@PageRevisionID", this.PageRevisionID);
            insertStatement.Parameters.AddWithValue("@CompressionTypeID", this.CompressionTypeID);
            insertStatement.Parameters.AddWithValue("@UncompressedSizeChars", this.UncompressedSizeChars);
            insertStatement.Parameters.AddWithValue("@BasePageRevisionID", this.BasePageRevisionID.HasValue ? this.BasePageRevisionID.Value : DBNull.Value);
            insertStatement.Parameters.AddWithValue("@ContentHash", this.ContentHash);
            insertStatement.Parameters.AddWithValue("@Payload", this.Payload);

            try
            {
                insertStatement.ExecuteNonQuery();
            }
            catch (SqlException ex)
            {
                throw new Exception($"Error inserting PageRevisionText for PageID {this.PageID} in NamespaceID {this.NamespaceID}, PageRevisionID {this.PageRevisionID}: {ex.Message}", ex);
            }
        }
    }
}
