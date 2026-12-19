using Microsoft.Data.SqlClient;


namespace WikiLoaderEngine
{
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

        public void Insert(SqlConnection conn)
        {
            using SqlCommand insertStatement = new(
                """
                INSERT INTO [PageRevisionText] (NamespaceID, PageID, PageRevisionID, Payload, CompressionTypeID, UncompressedSizeChars, BasePageRevisionID, ContentHash, RunID)
                     VALUES (@NamespaceID, @PageID, @PageRevisionID, @Payload, @CompressionTypeID, @UncompressedSizeChars, @BasePageRevisionID, @ContentHash, @RunID)
                """, conn);

            insertStatement.Parameters.AddWithValue("@RunID", this.RunID);
            insertStatement.Parameters.AddWithValue("@NamespaceID", this.NamespaceID);
            insertStatement.Parameters.AddWithValue("@PageID", this.PageID);
            insertStatement.Parameters.AddWithValue("@PageRevisionID", this.PageRevisionID);
            insertStatement.Parameters.AddWithValue("@CompressionTypeID", this.CompressionTypeID);
            insertStatement.Parameters.AddWithValue("@UncompressedSizeChars", this.UncompressedSizeChars);
            insertStatement.Parameters.AddWithValue("@BasePageRevisionID", this.BasePageRevisionID.HasValue ? this.BasePageRevisionID.Value : DBNull.Value);
            insertStatement.Parameters.AddWithValue("@ContentHash", this.ContentHash);
            insertStatement.Parameters.AddWithValue("@Payload", this.Payload);

            insertStatement.ExecuteNonQuery();
        }
    }
}
