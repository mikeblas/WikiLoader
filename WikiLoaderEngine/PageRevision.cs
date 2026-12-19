namespace WikiLoaderEngine
{
    using System;

    /// <summary>
    /// <para>Represents a revision to a Page.</para>
    /// <para>https://www.mediawiki.org/wiki/Manual:Revision_table</para>
    ///
    /// </summary>
    internal class PageRevision
    {
        private readonly long parentRevisionId = 0;
        private readonly int namespaceId = 0;
        private readonly long pageRevisionId = 0;
        private readonly DateTime timestamp = DateTime.MinValue;
        private readonly User? contributor = null;
        private readonly string? comment = null;
        private readonly bool minor = false;
        private readonly bool commentDeleted = false;
        private readonly bool textDeleted = false;

        private int textLength = 0;
        private string? text = null;

        public PageRevision(long parentRevisionId, int namespaceId, long revisionId, DateTime timestamp, User? contributor, string? comment, string? text, bool minor)
        {
            this.parentRevisionId = parentRevisionId;
            this.namespaceId = namespaceId;
            this.pageRevisionId = revisionId;
            this.timestamp = timestamp;
            this.contributor = contributor;
            this.comment = comment;
            this.text = text;
            if (this.text == null)
            {
                this.textLength = 0;
                this.textDeleted = true;
            }
            else
            {
                this.textLength = this.text.Length;
                this.textDeleted = false;
            }

            this.minor = minor;
        }

        public int NamespaceId
        {
            get { return this.namespaceId; }
        }

        public long PageRevisionId
        {
            get { return this.pageRevisionId; }
        }

        public long ParentRevisionId
        {
            get { return this.parentRevisionId; }
        }

        public User? Contributor
        {
            get { return this.contributor; }
        }

        public DateTime TimeStamp
        {
            get { return this.timestamp; }
        }

        public string? Comment
        {
            get { return this.comment; }
            // set { comment = value; }
        }

        public bool CommentDeleted
        {
            get { return this.commentDeleted; }
        }

        public bool TextDeleted
        {
            get { return this.textDeleted; }
        }

        public string? Text
        {
            get
            {
                return this.text;
            }

            set
            {
                this.text = value;
                if (this.text != null)
                    this.textLength = this.text.Length;
                else
                    this.textLength = 0;
            }
        }

        public bool TextAvailable
        {
            get
            {
                return this.text != null;
            }
        }

        public int TextLength
        {
            get { return this.textLength; }
        }

        public bool IsMinor
        {
            get { return this.minor; }
        }
    }
}
