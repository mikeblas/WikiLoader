namespace WikiLoaderEngine
{
    using System.Collections.Concurrent;
    using System.Data;
    using System.Diagnostics;
    using System.Security.Cryptography;
    using System.Text;
    using Microsoft.Data.SqlClient;

    // Install-package VCDiff
    // see https://www.nuget.org/packages/VCDiff/ for docs on VCDiff , which is a C# implementation of the VCDIFF algorithm for delta encoding and decoding.
    using VCDiff.Decoders;
    using VCDiff.Encoders;
    using VCDiff.Includes;

    /// <summary>
    /// Class that represents a single page. It directly holds the page name, the page's namespaceID,
    /// and the pageID. It contains a list of zero or more revisions of the page,
    /// each an instance of the PageRevision class.
    /// </summary>
    internal class Page : IInsertable
    {
        /// <summary>
        /// Name of the page we represent.
        /// </summary>
        private readonly string pageName;

        /// <summary>
        /// Name of the page redirected to, null if not a redirect.
        /// </summary>
        private readonly string? redirectTitle;

        /// <summary>
        /// Namespace which holds that page.
        /// </summary>
        private readonly int namespaceID = 0;

        /// <summary>
        /// PageRevisionID number of this page.
        /// </summary>
        private readonly long pageID = 0;

        private readonly long runID;
        private readonly long filePosition;

        private int usersAdded = 0;
        private int usersAlready = 0;
        private int revsAdded = 0;
        private int revsAlready = 0;
        private int pageTextAdded = 0;

        private string state = "idle";

        /// <summary>
        /// set indicating which users we've already inserted.
        /// </summary>
        private static readonly ConcurrentDictionary<long, bool> InsertedUserSet = new ();

        /// <summary>
        /// Map of revisions from RevisionID to the PageRevision at that PageRevisionID.
        /// </summary>
        private readonly SortedList<long, PageRevision> revisions = [];

        /// <summary>
        /// Initializes a new instance of the <see cref="Page"/> class.
        /// </summary>
        /// <param name="namespaceID">namespaceID where this page lives.</param>
        /// <param name="pageID">pageID for this page.</param>
        /// <param name="pageName">name of this page.</param>
        /// <param name="redirectName">name of page this redirects to, null if not a redirect.</param>
        /// <param name="runId">RunID we're working.</param>
        /// <param name="filePosition">position of file to start working (0 if entire file).</param>
        public Page(int namespaceID, long pageID, string pageName, string? redirectName, long runId, long filePosition)
        {
            this.namespaceID = namespaceID;
            this.pageName = pageName;
            this.pageID = pageID;
            //TODO: add truncation logging
            if (redirectName?.Length > 510)
                this.redirectTitle = redirectName[..510];
            else
                this.redirectTitle = redirectName;
            this.runID = runId;
            this.filePosition = filePosition;
        }

        /// <summary>
        /// add a revision to the history of this page in memory.
        /// </summary>
        /// <param name="pr">PageRevision to be added.</param>
        public void AddRevision(PageRevision pr)
        {
            if (this.revisions.TryGetValue(pr.PageRevisionId, out PageRevision? value1))
            {
                Console.WriteLine($"Page [[{this.pageName}]] already has revision {pr.PageRevisionId}");
                Console.WriteLine($"current: {value1.TimeStamp} with id {value1.PageRevisionId}, parent id {value1.ParentRevisionId}");
                Console.WriteLine($"    new: {pr.TimeStamp} with id {pr.PageRevisionId}, parent id {pr.ParentRevisionId}");
            }

            this.revisions.Add(pr.PageRevisionId, pr);

            // always keep first and last revisions
            // keep every 100th revision
            // keep the most recent revision
            int nCandidate = this.revisions.Count - 2;
            if (nCandidate > 0 && nCandidate % 100 != 0)
            {
                this.revisions.Values[nCandidate].Text = null;
            }
        }

        /// <summary>
        /// Insert this page, all its revisions, text, and related users.
        /// </summary>
        /// <param name="pump">reference to our database pump.</param>
        /// <param name="conn">connection to use for insertion.</param>
        /// <param name="progress">InsertableProgress interface for progress callbacks.</param>
        /// <param name="parserProgress">IXmlDumpParserProgress interface which receives notifications for completed pages.</param>
        public void Insert(DatabasePump pump, SqlConnection conn, IInsertableProgress progress, IXmlDumpParserProgress parserProgress)
        {
            if (this.pageID == 3281457)
            {
                Console.WriteLine("About to process a troublesome record!");
            }

            // first, insert the page record itself
            long pageStartTime = Stopwatch.GetTimestamp();
            state = "inserting page";
            this.InsertPage(pump, progress, conn);
            TimeSpan pageTime = Stopwatch.GetElapsedTime(pageStartTime);

            // see what revisions are needed
            long revisionsReadStartTime = Stopwatch.GetTimestamp();
            var (neededRevisions, neededTextRevisions) = this.FindNeededRevisions(pump, progress, conn);
            TimeSpan revisionsReadTime = Stopwatch.GetElapsedTime(revisionsReadStartTime);

            // tally pending revisions for status
            progress.AddPendingRevisions(neededRevisions.Count);
            progress.AddPendingTextRevisions(neededTextRevisions.Count);

            // insert users for those revisions
            long usersStartTime = Stopwatch.GetTimestamp();
            state = "inserting users";
            this.InsertUsers(pump, neededRevisions.Values, neededTextRevisions.Values, conn);
            TimeSpan usersTime = Stopwatch.GetElapsedTime(usersStartTime);

            // then, insert the revisions themselves
            long revisionsStartTime = Stopwatch.GetTimestamp();
            this.BulkInsertPageRevisions(pump, progress, neededRevisions, conn);
            TimeSpan revisionsTime = Stopwatch.GetElapsedTime(revisionsStartTime);

            // insert the text that we have
            long revisionsTextStartTime = Stopwatch.GetTimestamp();
            state = "inserting text";
            // this.InsertRevisionTextWithDiffs2(pump, conn);
            this.InsertRevisionTextWithReverseDiffs(pump, conn, neededTextRevisions);
            TimeSpan revisionsTextTime = Stopwatch.GetElapsedTime(revisionsTextStartTime);

            // with both PageRevision and PageRevisionText done, we can count the work done
            progress.CompletePendingRevisions(neededRevisions.Count);
            progress.CompletePendingTextRevisions(neededTextRevisions.Count);

            long progressStartTime = Stopwatch.GetTimestamp();
            state = "updating progress";
            pump.UpdateRunProgress(conn, this.filePosition, this.pageID);
            TimeSpan progressTime = Stopwatch.GetElapsedTime(progressStartTime);

            long totalMilliseconds = (long) (usersTime.TotalMilliseconds + pageTime.TotalMilliseconds + revisionsReadTime.TotalMilliseconds + revisionsTime.TotalMilliseconds + revisionsTextTime.TotalMilliseconds + progressTime.TotalMilliseconds);

            parserProgress.CompletedPage(this.pageName, this.usersAdded, this.usersAlready, this.revsAdded, this.revsAlready, this.pageTextAdded, totalMilliseconds);

            state = "complete";

            /*
            Console.WriteLine($"   {this.pageName}: usersTime: {usersTime.ElapsedMilliseconds}, pageTime: {pageTime.ElapsedMilliseconds}, " +
                $"revisionsTime: {revisionsTime.ElapsedMilliseconds}, revisionsTextTime: {revisionsTextTime.ElapsedMilliseconds}, " +
                $"revisionsReadTime: {revisionsReadTime.ElapsedMilliseconds}, progressTime: {progressTime.ElapsedMilliseconds}");
            */
        }

        private void InsertUsers(DatabasePump pump, IList<PageRevision> neededRevisions, IList<PageRevision> neededTextRevisions, SqlConnection conn)
        {
            if (neededRevisions.Count == 0 && neededTextRevisions.Count == 0)
                return;

            // build a list of the users not before inserted
            HashSet<User> neededUsers = [];
            foreach (PageRevision pr in neededRevisions)
            {
                if (pr.Contributor == null)
                    continue;

                if (!pr.Contributor.IsAnonymous)
                {
                    if (InsertedUserSet.TryAdd(pr.Contributor.ID, true))
                    {
                        if (!neededUsers.Contains(pr.Contributor))
                            neededUsers.Add(pr.Contributor);
                    }
                }
            }


            foreach (PageRevision pr in neededTextRevisions)
            {
                if (pr.Contributor == null)
                    continue;

                if (!pr.Contributor.IsAnonymous)
                {
                    if (InsertedUserSet.TryAdd(pr.Contributor.ID, true))
                    {
                        if (!neededUsers.Contains(pr.Contributor))
                            neededUsers.Add(pr.Contributor);
                    }
                }
            }



            if (neededUsers.Count >= 50)
            {
                BulkInsertUsers(pump, neededUsers.ToArray(), conn);
            }
            else if (neededUsers.Count != 0)
            {
                // do it directly one by each
                SqlCommand cmd = new(
                    """
                    INSERT INTO [User] (UserID, UserName, RunID)
                         VALUES (@UserID, @UserName, @RunID)
                    """, conn);

                foreach (User u in neededUsers)
                {
                    cmd.Parameters.Clear();

                    cmd.Parameters.AddWithValue("@UserID", u.ID);
                    cmd.Parameters.AddWithValue("@UserName", u.Name);
                    cmd.Parameters.AddWithValue("@RunID", this.runID);

                    try
                    {
                        this.usersAdded += cmd.ExecuteNonQuery();
                        InsertedUserSet.TryAdd(u.ID, true);
                    }
                    catch (SqlException sex) when (sex.Number == 2627)
                    {
                        this.usersAlready += 1;
                    }
                }
            }
        }

        /// <summary>
        /// Insert the users who have edited this page.
        /// </summary>
        /// <param name="pump">DatabasePump to record our activity.</param>
        /// <param name="conn">connection to use for insertion.</param>
        private void BulkInsertUsers(DatabasePump pump, IList<User> neededUsers, SqlConnection conn)
        {
            if (neededUsers.Count == 0)
                return;

            // build a unique temporary table name
            string tempTableName = $"#Users_{System.Environment.MachineName}_{Environment.CurrentManagedThreadId}";

            // create that temporary table
            using var tableCreate = new SqlCommand(
                $"CREATE TABLE [{tempTableName}] (" +
                "	UserID BIGINT NOT NULL," +
                "	RunID BIGINT NOT NULL," +
                "	UserName NVARCHAR(128) COLLATE SQL_Latin1_General_CP1_CS_AS NOT NULL);", conn);
            tableCreate.ExecuteNonQuery();

            long bulkActivity = -1;

            try
            {
                // bulk insert into the temporary table
                UserDataReader udr = new (neededUsers);
                SqlBulkCopy sbc = new (conn);

                bulkActivity = pump.StartActivity("Bulk Insert Users", this.namespaceID, this.pageID, udr.Count);

                sbc.DestinationTableName = tempTableName;
                sbc.ColumnMappings.Add("UserID", "UserID");
                sbc.ColumnMappings.Add("UserName", "UserName");
                Trace.Assert(conn.State == ConnectionState.Open);
                sbc.WriteToServer(udr);
                Trace.Assert(conn.State == ConnectionState.Open);

                pump.CompleteActivity(bulkActivity, udr.Count, null);
                bulkActivity = -1;

                // merge up.
                SqlException? mergeException = null;
                for (int retries = 10; retries > 0; retries--)
                {
                    long mergeActivity = pump.StartActivity("Merge Users", this.namespaceID, this.pageID, udr.Count);
                    try
                    {
                        using var tableMerge = new SqlCommand(
                            "MERGE INTO [User] WITH (HOLDLOCK) " +
                            $"USING [{tempTableName}] AS SRC ON [User].UserID = SRC.UserID " +
                            "WHEN NOT MATCHED THEN " +
                            " INSERT (UserID, UserName, RunID) VALUES (SRC.UserID, SRC.UserName, SRC.RunID);", conn);
                        tableMerge.CommandTimeout = 300;
                        this.usersAdded = tableMerge.ExecuteNonQuery();
                        this.usersAlready = udr.Count - this.usersAdded;
                        mergeException = null;
                        break;
                    }
                    catch (SqlException sex)
                    {
                        if (sex.Number == 1205)
                        {
                            Console.WriteLine($"[[{this.pageName}]]: Deadlock encountered during USER merge of {udr.Count} rows. Retry {retries}");
                            mergeException = sex;
                            Thread.Sleep(2500);
                            continue;
                        }
                        else if (sex.Number == -2)
                        {
                            Console.WriteLine($"[[{this.pageName}]]: Timeout encountered during USER merge of {udr.Count} rows. Retry {retries}");
                            mergeException = sex;
                            Thread.Sleep(2500);
                            continue;
                        }
                        else
                        {
                            Console.WriteLine($"[[{this.pageName}]]: Exception during USER merge of {udr.Count} rows. {sex.Number}: {sex.Source}\n{sex.Message}");
                            throw;
                        }
                    }
                    catch (InvalidOperationException ioe)
                    {
                        Console.WriteLine($"[[{this.pageName}]]: Exception during PageRevision merge of {udr.Count} rows. {ioe.Message}\n{ioe.StackTrace}");
                        throw;
                    }
                    finally
                    {
                        pump.CompleteActivity(mergeActivity, this.usersAdded, mergeException?.Message);
                    }

                }

                if (mergeException != null)
                {
                    Console.WriteLine($"[[{this.pageName}]]: USER merge failed 10 times: {mergeException.Number}, {mergeException.Source}\n{mergeException.Message}");
                    throw mergeException;
                }
            }
            catch (Exception ex)
            {
                if (bulkActivity != -1)
                {
                    pump.CompleteActivity(bulkActivity, null, ex.Message);
                    bulkActivity = -1;
                }
            }
            finally
            {
                // drop the temporary table
                using var tableDrop = new SqlCommand($"DROP TABLE [{tempTableName}]", conn);
                tableDrop.ExecuteNonQuery();
            }
        }

        private PageRevisionText InsertRevisionTextKey(DatabasePump pump, SqlConnection conn, PageRevision pr)
        {
            if (pr.Text == null)
                throw new InvalidOperationException("Attempt to insert a PageRevision with no text");

            // make the text we've got into Encoding.Unicode, and then hash those bytes with SHA1
            byte[] inputBytes = Encoding.Unicode.GetBytes(pr.Text);
            byte[] hashBytes = SHA1.HashData(inputBytes);

            PageRevisionText prt = new()
            {
                NamespaceID = this.namespaceID,
                PageID = this.pageID,
                PageRevisionID = pr.PageRevisionId,
                CompressionTypeID = (int)PageRevisionCompressionTypeID.PlainUnicodeText,
                BasePageRevisionID = null,
                ContentHash = hashBytes,
                Payload = inputBytes,
                RunID = pump.RunID,
                UncompressedSizeChars = pr.Text.Length,
            };

            prt.Insert(conn);

            UpdateTextAvailable(conn, true, prt.NamespaceID, prt.PageID, prt.PageRevisionID);

            return prt;
        }

        /// <summary>
        /// Mark the page text as being available (or not) given the PageRevisionID of the page.
        /// </summary>
        /// <param name="conn">SqlConnection to use for the change.</param>
        /// <param name="available">True to mark text available, False if not available.</param>
        /// <param name="namespaceID">integer namespace PageRevisionID of the page.</param>
        /// <param name="pageID">PageID for the page to be marked.</param>
        /// <param name="pageRevisionID">PageRevisionID for the page to be marked.</param>
        private static void UpdateTextAvailable(SqlConnection conn, bool available, int namespaceID, long pageID, long pageRevisionID)
        {
            using SqlCommand update = new(
                """
                UPDATE PageRevision
                   SET TextAvailable = @Available
                 WHERE NamespaceID = @NamespaceID AND PageID = @PageID AND PageRevisionID = @PageRevisionID
                """, conn);
            update.Parameters.AddWithValue("@Available", available);
            update.Parameters.AddWithValue("@NamespaceID", namespaceID);
            update.Parameters.AddWithValue("@PageID", pageID);
            update.Parameters.AddWithValue("@PageRevisionID", pageRevisionID);
            update.ExecuteNonQuery();
        }

        private PageRevisionText? AddToReverseDiffChain(DatabasePump pump, SqlConnection conn, PageRevision pr)
        {
            if (pr.Text == null)
                throw new InvalidOperationException("text cannot be null");

            // find the newest PageRevisionText record for any version of this page previous to what we're inserting.
            // For this query, parameter-sensitive plans will occasionally make a clustered index scan
            // (possibly because of the inequality on the PageRevisionID clause?) and run very slowly.
            // The OPTION disables parameter sensitive plan, which seems like the most direct way to get the
            // desired behaviour; an alternative might be WITH (INDEX(PageRevisionText_AKLEN)), which will
            // focus on the NamespaceID and PageID columns that limit to just a handful of rows.
            SqlCommand findNewest = new(
                """
                 SELECT TOP 1 NamespaceID, PageID, PageRevisionID, RunID, CompressionTypeID, UncompressedSizeChars, BasePageRevisionID, ContentHash, Payload
                   FROM PageRevisionText
                  WHERE NamespaceID = @NamespaceID AND PageID = @PageID
                    AND PageRevisionID <= @PageRevisionID
               ORDER BY PageRevisionID DESC
               OPTION (USE HINT('DISABLE_PARAMETER_SENSITIVE_PLAN'))
               """, conn);

            findNewest.Parameters.AddWithValue("@NamespaceID", this.namespaceID);
            findNewest.Parameters.AddWithValue("@PageID", this.pageID);
            findNewest.Parameters.AddWithValue("@PageRevisionID", pr.PageRevisionId);
            findNewest.CommandTimeout = 360;

            var timer = new Stopwatch();
            timer.Start();

            PageRevisionText? previousVersion = null;
            try
            {
                using SqlDataReader findNewestReader = findNewest.ExecuteReader();
                if (findNewestReader.Read())
                {
                    previousVersion = PageRevisionText.FromReader(findNewestReader);
                }

                findNewestReader.Close();
            }
            catch (SqlException sex)
            {
                Console.WriteLine($"[[{this.pageName}]]: AddToReverseDiffChain query took {timer.ElapsedMilliseconds} ms to find previous version for NamespaceID = {this.namespaceID} AND PageID = {this.pageID} AND PageRevisionID = {pr.PageRevisionId}");
                Console.WriteLine("SQL Exception!!!!!");
                throw;
            }

            timer.Stop();
            if (timer.ElapsedMilliseconds > 10000)
            {
                Console.WriteLine($"[[{this.pageName}]]: AddToReverseDiffChain query took {timer.ElapsedMilliseconds} ms to find previous version for NamespaceID = {this.namespaceID} AND PageID = {this.pageID} AND PageRevisionID = {pr.PageRevisionId}");
                Console.WriteLine("TOO LONG!!!!!!");
            }

            // if there is no previous version, we can't create a diff, so just insert the full text for this revision
            if (previousVersion == null)
            {
                return this.InsertRevisionTextKey(pump, conn, pr);
            }

            // same version, nothing to do
            if (previousVersion.PageRevisionID == pr.PageRevisionId)
            {
                return null;
            }

            // convert the inserting text to Unicode bytes for the payload,
            // and hash those bytes with SHA1 so we have our checksum
            byte[] textBytes = Encoding.Unicode.GetBytes(pr.Text);
            byte[] hashBytes = SHA1.HashData(textBytes);

            PageRevisionText prtNewVersion = new()
            {
                NamespaceID = this.namespaceID,
                PageID = this.pageID,
                PageRevisionID = pr.PageRevisionId,
                CompressionTypeID = (int)PageRevisionCompressionTypeID.PlainUnicodeText,
                BasePageRevisionID = null,
                ContentHash = hashBytes,
                Payload = textBytes,
                RunID = pump.RunID,
                UncompressedSizeChars = pr.Text.Length,
            };

            // diff
            using var dictionary = new MemoryStream(textBytes);
            using var target = new MemoryStream(previousVersion.Payload);
            using var diffOutput = new MemoryStream();

            // create the encoder with the dictionary, target, and diffOutput streams
            using var encoder = new VcEncoder(dictionary, target, diffOutput);

            VCDiffResult result = encoder.Encode();
            if (result != VCDiffResult.SUCCESS)
            {
                throw new InvalidOperationException($"VCDiff encoding failed: {result}");
            }

            // modify fields in the previousVersion structure to point at the new version, and to have the diff as its payload
            previousVersion.BasePageRevisionID = prtNewVersion.PageRevisionID;
            previousVersion.Payload = diffOutput.ToArray();
            previousVersion.CompressionTypeID = (int)PageRevisionCompressionTypeID.VCDiffUnicodeText;


            // with a transaction ...
            using var updateTransaction = conn.BeginTransaction();

            // insert the new version of the text, which is the full text for this revision
            // do this first, since the UPDATE will reference it as the BasePageRevisionID for the previous version
            try
            {
                prtNewVersion.Insert(conn, updateTransaction);
            }
            catch (SqlException sex)
            {
                Console.WriteLine($"[[{this.pageName}]]: AddToReverseDiffChain query took {timer.ElapsedMilliseconds} ms to find previous version for NamespaceID = {this.namespaceID} AND PageID = {this.pageID} AND PageRevisionID = {pr.PageRevisionId}");
                Console.WriteLine("SQL Exception!!!!!");
                throw;
            }

            // now update the old one with the diff and the new BasePageRevisionID
            using SqlCommand update = new(
                """
                UPDATE PageRevisionText 
                   SET Payload = @Payload,
                      CompressionTypeID = @CompressionTypeID,
                      BasePageRevisionID = @BasePageRevisionID
                WHERE PageRevisionID = @PageRevisionID AND NamespaceID = @NamespaceID AND PageID = @PageID
                """, conn, updateTransaction);
            update.Parameters.AddWithValue("@Payload", previousVersion.Payload);
            update.Parameters.AddWithValue("@CompressionTypeID", previousVersion.CompressionTypeID);
            update.Parameters.AddWithValue("@BasePageRevisionID", previousVersion.BasePageRevisionID);
            update.Parameters.AddWithValue("@NamespaceID", previousVersion.NamespaceID);
            update.Parameters.AddWithValue("@PageID", previousVersion.PageID);
            update.Parameters.AddWithValue("@PageRevisionID", previousVersion.PageRevisionID);
            update.ExecuteNonQuery();

            // all done, commit both actions
            updateTransaction.Commit();

            return prtNewVersion;
        }

        private PageRevisionText? AddToDiffChain(DatabasePump pump, SqlConnection conn, PageRevision pr)
        {
            if (pr.Text == null)
                throw new InvalidOperationException("PageRevision text cannot be null");

            List<PageRevisionText> chain = [];

            SqlCommand selectChain = new(
                """
                WITH RevisionChain AS
                (
                    -- Anchor: starting revision
                    SELECT TOP 1
                        RunID,
                        NamespaceID,
                        PageID,
                        PageRevisionID,
                        ContentHash,
                        CompressionTypeID,
                        BasePageRevisionID,
                        Payload,
                        UncompressedSizeChars,
                        0 AS Depth
                    FROM PageRevisionText
                    WHERE PageRevisionID <= @PageRevisionID
                        AND NamespaceID = @NamespaceID AND PageID = @PageID
                    ORDER BY PageRevisionID DESC

                    UNION ALL

                    -- Recursive member: follow the base revision
                    SELECT
                        p.RunID,
                        p.NamespaceID,
                        p.PageID,
                        p.PageRevisionID,
                        p.ContentHash,
                        p.CompressionTypeID,
                        p.BasePageRevisionID,
                        p.Payload,
                        p.UncompressedSizeChars,
                        r.Depth + 1
                    FROM RevisionChain AS r
                    INNER JOIN PageRevisionText AS p
                        ON p.PageRevisionID = r.BasePageRevisionID
                        AND p.PageID = r.PageID
                        AND p.NamespaceID = r.NamespaceID
                    WHERE r.CompressionTypeID <> 0
                )
                SELECT *
                FROM RevisionChain
                ORDER BY PageRevisionID
                OPTION (MAXRECURSION 32767);
                """, conn);

            selectChain.Parameters.AddWithValue("@PageRevisionID", pr.PageRevisionId);
            selectChain.Parameters.AddWithValue("@NamespaceID", this.namespaceID);
            selectChain.Parameters.AddWithValue("@PageID", this.pageID);

            using SqlDataReader reader = selectChain.ExecuteReader();

            while (reader.Read())
            {
                PageRevisionText prtReader = PageRevisionText.FromReader(reader);
                chain.Add(prtReader);
                Console.WriteLine($"{this.pageID}, {pr.PageRevisionId} AddDiffToChain: {prtReader.PageRevisionID}, {prtReader.BasePageRevisionID}, {prtReader.CompressionTypeID}");
            }

            reader.Close();

            if (chain.Count == 0)
            {
                // no previous revision found, so we can't create a diff
                // just insert the full text for this revision
                return this.InsertRevisionTextKey(pump, conn, pr);
            }

            if (chain[^1].PageRevisionID == pr.PageRevisionId)
            {
                // the chain ended with this diff, so we don't reinsert it
                return null;
            }

            // we'll have to expand the diffs in the chain to get the last text
            // then we can diff that against the new revision and insert that diff
            string[] chainedText = new string[chain.Count];

            for (int i = 0; i < chain.Count; i++)
            {
                PageRevisionText chainPrt = chain[i];
                if (chainPrt.CompressionTypeID == 0)
                {
                    // full text
                    chainedText[i] = Encoding.Unicode.GetString(chainPrt.Payload);
                }
                else if (chainPrt.CompressionTypeID == 1)
                {
                    // diff
                    using var chainDictionary = new MemoryStream(Encoding.Unicode.GetBytes(chainedText[i - 1]));
                    using var chainTarget = new MemoryStream(chainPrt.Payload);
                    using var chainOutput = new MemoryStream();
                    using var decoder = new VcDecoder(chainDictionary, chainTarget, chainOutput);

                    VCDiffResult chainResult = decoder.Decode(out long bytesWritten);
                    if (chainResult != VCDiffResult.SUCCESS)
                    {
                        throw new InvalidOperationException($"VCDiff decoding failed: {chainResult}");
                    }

                    chainedText[i] = Encoding.Unicode.GetString(chainOutput.ToArray());
                }
                else
                {
                    throw new InvalidOperationException($"Unknown CompressionTypeID {chainPrt.CompressionTypeID} for PageRevisionID {chainPrt.PageRevisionID}");
                }

                // hash the text to verify it matches the DiffHash
                byte[] chainedTextBytes = Encoding.Unicode.GetBytes(chainedText[i]);
                byte[] chainedHashBytes = SHA1.HashData(chainedTextBytes);
                byte[] diffHash = chain[i].ContentHash;
                if (!diffHash.SequenceEqual(chainedHashBytes))
                {
                    throw new InvalidOperationException($"Hash didn't match on payload after diff applied: {chain[i].NamespaceID}, {chain[i].PageID}, {chain[i].PageRevisionID}");
                }
            }

            // now that we have the text all stacked up, we can build the new diff
            using var dictionary = new MemoryStream(Encoding.Unicode.GetBytes(chainedText[^1]));

            // hash the original text with SHA1 to get the content hash for the diff
            byte[] textBytes = Encoding.Unicode.GetBytes(pr.Text);
            byte[] hashBytes = SHA1.HashData(textBytes);

            using var target = new MemoryStream(textBytes);
            using var output = new MemoryStream();

            // create the encoder with the dictionary, target, and diffOutput streams
            using var encoder = new VcEncoder(dictionary, target, output);

            VCDiffResult result = encoder.Encode();
            if (result != VCDiffResult.SUCCESS)
            {
                throw new InvalidOperationException($"VCDiff encoding failed: {result}");
            }

            var diffBytes = output.ToArray();

            PageRevisionText prt = new()
            {
                NamespaceID = pr.NamespaceId,
                PageID = this.pageID,
                PageRevisionID = pr.PageRevisionId,
                CompressionTypeID = (int)PageRevisionCompressionTypeID.VCDiffUnicodeText, // 1 for diff
                BasePageRevisionID = chain[^1].PageRevisionID,
                ContentHash = hashBytes,
                Payload = diffBytes,
                RunID = pump.RunID,
                UncompressedSizeChars = pr.Text.Length,
            };

            prt.Insert(conn);

            return prt;
        }

        /// <summary>
        /// Insert a text revision into the PageRevisionsText table. We'll find the newest version of the text (which will be plain text)
        /// and replace it with a diff to the version to be inserted. The version to be inserted is added as plain text. With this
        /// mechanism, the current version is always plain text and preceding versions are reverse diffs going backward from it.
        /// </summary>
        /// <param name="pump">DatabasePump object to use.</param>
        /// <param name="conn">SqlConnection object to use.</param>
        /// <param name="neededTextRevisions">List of needed text revisions.</param>
        private void InsertRevisionTextWithReverseDiffs(DatabasePump pump, SqlConnection conn, SortedList<long, PageRevision> neededTextRevisions)
        {
            /*
            // list of PageRevisions we'll actually work
            List<PageRevision> revisions = [];
            foreach (PageRevision pr in this.revisions.Values)
            {
                // only consider pages that have text
                if (pr.Text != null)
                    revisions.Add(pr);
            }
            */

            long bulkActivity = pump.StartActivity("Insert Text", this.namespaceID, this.pageID, neededTextRevisions.Count);

            // if we would insert nothing, skip all this work
            if (neededTextRevisions.Count == 0)
            {
                pump.CompleteActivity(bulkActivity, 0, "No text to insert");
                return;
            }

            // sort the list we have by RevisionID oldest to newest, so we can find the newest text to diff against.
            //REVIEW: should this sort be oldest to newest, or newest to oldest?
            // the existing code sorts in ascending PageRevisionID order, which is oldest to newest.
            List<PageRevision> revs = [.. neededTextRevisions.Values];
            revs.Sort((a, b) => a.PageRevisionId.CompareTo(b.PageRevisionId));

            // examine each revision we want to insert and decide what to do ...
            foreach (PageRevision pr in revs)
            {
                this.AddToReverseDiffChain(pump, conn, pr);
                this.pageTextAdded += 1;
            }
        }

        /// <summary>
        /// Insert text revisions into the PageRevisionsText table. This method will attempt to find a previous revision of the text and
        /// insert a diff instead of the full text.  It works the list of revisions this Page object has, and for each revision that has.
        /// </summary>
        /// <param name="pump">DatabasePump object to use.</param>
        /// <param name="conn">SqlConnection object to use.</param>
        private void InsertRevisionTextWithDiffs2(DatabasePump pump, SqlConnection conn)
        {
            // list of PageRevisions we'll actually work
            List<PageRevision> revisions = [];
            foreach (PageRevision pr in this.revisions.Values)
            {
                // only consider pages that have text
                if (pr.Text != null)
                    revisions.Add(pr);
            }

            long bulkActivity = pump.StartActivity("Insert Text", this.namespaceID, this.pageID, revisions.Count);

            // if we would insert nothing, skip all this work
            if (revisions.Count == 0)
            {
                pump.CompleteActivity(bulkActivity, 0, "No text to insert");
                return;
            }

            // sort the list we have by RevisionID, so we can find the newest text to diff against
            revisions.Sort((a, b) => a.PageRevisionId.CompareTo(b.PageRevisionId));

            // examine each revision we want to insert and decide what to do ...
            foreach (PageRevision pr in revisions)
            {
                this.AddToReverseDiffChain(pump, conn, pr);
            }
        }


        /// <summary>
        /// Checks the database to see which versions of a page exist. Subtracts that list from the list
        /// that's in the file we're processing, and returns that list -- which indicates the pages that
        /// should actually be inserted.
        /// </summary>
        /// <param name="pump">pump object to work.</param>
        /// <param name="progress">progress interface.</param>
        /// <param name="conn">database connection for queries.</param>
        /// <returns>A tuple containing two SortedLists of PageRevision objects, ordered by the PageRevisionId. The first list contains the needed revisions, and the second list contains the needed text revisions.</returns>
        private (SortedList<long, PageRevision> NeededRevisions, SortedList<long, PageRevision> NeededTextRevisions) FindNeededRevisions(DatabasePump pump, IInsertableProgress progress, SqlConnection conn)
        {
            long checkActivityID = pump.StartActivity("Check existing PageRevisions", this.namespaceID, this.pageID, this.revisions.Count);

            state = "read existing revisions";
            // build a hash set of all the known revisions of this page
            Dictionary<long, ExistingPageRevisionInfo> knownRevisions = [];

            using var selectCommand = new SqlCommand(
                """
                SELECT PageRevisionID, TextAvailable
                  FROM PageRevision
                 WHERE PageID = @PageID AND NamespaceID = @NamespaceID
                """, conn);
            selectCommand.Parameters.AddWithValue("@NamespaceID", this.namespaceID);
            selectCommand.Parameters.AddWithValue("@PageID", this.pageID);
            selectCommand.CommandTimeout = 3600;

            using (var reader = selectCommand.ExecuteReader())
            {
                while (reader.Read())
                {
                    ExistingPageRevisionInfo epri = new ()
                    {
                        PageRevisionID = (long)reader["PageRevisionID"],
                        TextAvailable = (bool)reader["TextAvailable"],
                    };
                    knownRevisions.Add(epri.PageRevisionID, epri);
                }
            }

            // Build a list of revisions we need; no cutoff dates -- it's an exhaustive comparison.
            // We might get a revision if it doesn't have text and we DO have the text in our input.
            // neededRevisions is the list of revisions that we need to insert into the database because we don't have them.
            // neededTextRevisions is the list of revisions that we need to insert only text for.
            SortedList<long, PageRevision> neededRevisions = [];
            SortedList<long, PageRevision> neededTextRevisions = [];

            // for each of the revisions we've read from the input, check to see what we have in the database.
            foreach ((long revID, var rev) in this.revisions)
            {
                // do we have it? skip it if we don't already have its text and have it here
                if (knownRevisions.TryGetValue(revID, out ExistingPageRevisionInfo? existingRevInfo))
                {
                    /*
                    // the page was found in the database. do we have the text in the database, and is the text available from the input?
                    // skip, unless new input has text and we don't already have it
                    if (!(!existingRevInfo.TextAvailable && rev.TextAvailable))
                    {
                        // progress.CompletePendingRevisions(1);
                        this.revsAlready += 1;
                        continue;
                    }
                    */

                    // the page was found in the database. If we do NOT have the text in the database, and it IS available
                    // from the input, then we need to insert it.
                    if (!existingRevInfo.TextAvailable && rev.TextAvailable)
                    {
                        neededTextRevisions.Add(revID, rev);
                    }
                    else
                    {
                        // progress.CompletePendingRevisions(1);
                        this.revsAlready += 1;
                    }
                }
                else
                {
                    // we don't have it, so we need to insert it
                    neededRevisions.Add(revID, rev);

                    // if we have the text, insert that too
                    if (rev.TextAvailable)
                    {
                        neededTextRevisions.Add(revID, rev);
                    }
                }
            }

            pump.CompleteActivity(checkActivityID, this.revisions.Count, null);

            return (neededRevisions, neededTextRevisions);
        }


        private void BulkInsertPageRevisions(DatabasePump pump, IInsertableProgress progress, SortedList<long, PageRevision> neededRevisions, SqlConnection conn)
        {
            long bulkActivityID = -1;

            state = "insert revisions";
            // now, bulk insert the ones we didn't find
            try
            {
                if (neededRevisions.Count > 0)
                {
                    bulkActivityID = pump.StartActivity("Bulk Insert PageRevisions", this.namespaceID, this.pageID, neededRevisions.Count);

                    // bulk insert into the temporary table
                    PageRevisionDataReader prdr = new (this.namespaceID, this.pageID, pump.RunID, neededRevisions.Values);
                    var sbc = new SqlBulkCopy(conn)
                    {
                        BulkCopyTimeout = 3600,
                        DestinationTableName = "PageRevision",
                    };

                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("PageID", "PageID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("RunID", "RunID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("NamespaceID", "NamespaceID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("PageRevisionID", "PageRevisionID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("ParentPageRevisionID", "ParentPageRevisionID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("RevisionWhen", "RevisionWhen"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("ContributorID", "ContributorID"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("Comment", "Comment"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("IsMinor", "IsMinor"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("ArticleTextLength", "ArticleTextLength"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("UserDeleted", "UserDeleted"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("TextDeleted", "TextDeleted"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("IPAddress", "IPAddress"));
                    sbc.ColumnMappings.Add(new SqlBulkCopyColumnMapping("TextAvailable", "TextAvailable"));

                    Trace.Assert(conn.State == ConnectionState.Open);
                    sbc.WriteToServer(prdr);
                    Trace.Assert(conn.State == ConnectionState.Open);

                    this.revsAdded += neededRevisions.Count;
                }
            }
            catch (Exception ex)
            {
                //NOTE: This can be called with a PK violation when text is found in a file, but the PageRevision already exists
                // (that is, PageRevision exists, but PageRevisionText does not)
                if (bulkActivityID != -1)
                {
                    pump.CompleteActivity(bulkActivityID, null, ex.Message);
                    bulkActivityID = -1;
                }
            }
            finally
            {
                if (bulkActivityID != -1)
                {
                    pump.CompleteActivity(bulkActivityID, neededRevisions.Count, null);
                }
            }
        }


        /// <summary>
        /// Insert the page object itself. There's no batching here, since pages are infrequent
        /// compared to all their revisions and text. Check to see if the page exists with a SELECT,
        /// then INSERT or UPDATE as needed because that proves to be faster.
        /// </summary>
        /// <param name="pump">Database pump object to record our activity.</param>
        /// <param name="progress">implementation of IProgress interface to track our work.</param>
        /// <param name="conn">Connection to use for insertion.</param>
        private void InsertPage(DatabasePump pump, IInsertableProgress progress, SqlConnection conn)
        {
            long activityID = pump.StartActivity("Insert Page", this.namespaceID, this.pageID, 1);
            state = "reading pages";

            // does page exist?
            using var cmdSelect = new SqlCommand(
                """
                SELECT PageID, NamespaceID, PageName
                  FROM [Page]
                 WHERE PageID = @PageID AND NamespaceID = @NamespaceID
                """, conn);
            cmdSelect.Parameters.AddWithValue("@PageID", this.pageID);
            cmdSelect.Parameters.AddWithValue("@NamespaceID", this.namespaceID);

            bool found = false;
            bool updateNeeded = false;
            using (var reader = cmdSelect.ExecuteReader())
            {
                while (reader.Read())
                {
                    found = true;
                    object o = reader["NamespaceID"];
                    if (o == null || o == DBNull.Value)
                    {
                        if (this.redirectTitle != null)
                            updateNeeded = true;
                    }
                    else
                    {
                        if (this.redirectTitle == null)
                            updateNeeded = true;
                    }

                    // is the page name different? If so, update it.
                    // This can happen when a page is renamed, but the PageID remains the same.
                    if (this.pageName != (string)reader["PageName"])
                    {
                        updateNeeded = true;
                    }
                }
            }

            state = "inserting page";
            Exception? exResult = null;
            int inserted = 0;
            try
            {
                // what did we find?
                if (!found)
                {
                    try
                    {
                        // not found, must insert
                        using var insertCmd = new SqlCommand("INSERT INTO [Page] (NamespaceID, PageID, RunID, PageName, RedirectTitle) VALUES (@NamespaceID, @PageID, @RunID, @PageName, @RedirectTitle);", conn);
                        insertCmd.Parameters.AddWithValue("@NamespaceID", this.namespaceID);
                        insertCmd.Parameters.AddWithValue("@PageID", this.pageID);
                        insertCmd.Parameters.AddWithValue("@RunID", this.runID);

                        if (this.redirectTitle == null)
                        {
                            insertCmd.Parameters.AddWithValue("@RedirectTitle", DBNull.Value);
                        }
                        else
                        {
                            string trimmedRedirectTitle = (this.redirectTitle.Length > 265) ? this.redirectTitle.Substring(0, 265) : this.redirectTitle;
                            insertCmd.Parameters.AddWithValue("@RedirectTitle", trimmedRedirectTitle);
                        }

                        string trimmedPageName = (this.pageName.Length > 265) ? this.pageName.Substring(0, 265) : this.pageName;
                        insertCmd.Parameters.AddWithValue("@PageName", trimmedPageName);

                        insertCmd.ExecuteNonQuery();
                        progress.InsertedPages(1);
                        inserted++;
                    }
                    catch (SqlException sex)
                    {
                        exResult = sex;
                        if (sex.Number == 8152 || sex.Number == 2628)
                        {
                            Console.WriteLine($"Error: page name is too long at {this.pageName.Length} characters");
                        }
                        else if (sex.Number == 2601 || sex.Number == 2627)
                        {
                            throw new InvalidOperationException("unexpected duplicate when adding page");
                        }
                        else
                        {
                            exResult = null;
                            throw;
                        }
                    }
                }
                else if (updateNeeded)
                {
                    // it's there, but not current. Do an update
                    using var updateCmd = new SqlCommand(
                        "UPDATE [Page] " +
                        "       SET RedirectTitle = @RedirectTitle," +
                        "           PageName = @PageName, " +
                        "           RunID = @RunID " +
                        " WHERE PageID = @PageID " +
                        "       AND NamespaceID = @NamespaceID;", conn);
                    updateCmd.Parameters.AddWithValue("@NamespaceID", this.namespaceID);
                    updateCmd.Parameters.AddWithValue("@PageID", this.pageID);
                    updateCmd.Parameters.AddWithValue("@RedirectTitle", this.redirectTitle ?? (object)DBNull.Value);
                    updateCmd.Parameters.AddWithValue("@PageName", this.pageName);
                    updateCmd.Parameters.AddWithValue("@RunID", this.runID);

                    updateCmd.ExecuteNonQuery();
                    exResult = null;
                }
            }
            catch (Exception ex)
            {
                exResult = ex;
            }
            finally
            {
                pump.CompleteActivity(activityID, inserted, exResult?.Message);
            }
        }


        /// <summary>
        /// Gets our object name; this is used to name the connection in SQL Server.
        /// </summary>
        string IInsertable.ObjectName
        {
            get { return "Page Inserter"; }
        }

        string IInsertable.ObjectTarget
        {
            get { return this.pageName; }
        }

        string IInsertable.ObjectState
        {
            get { return state; }
        }

        /// <summary>
        /// Gets the number of revisions we plan to insert.
        /// </summary>
        int IInsertable.RevisionCount
        {
            get { return this.revisions.Count; }
        }

        /// <summary>
        /// Gets the number of revisions remaining.
        /// </summary>
        int IInsertable.RemainingRevisionCount
        {
            get { return this.revisions.Count - this.revsAlready; }
        }
    }
}
