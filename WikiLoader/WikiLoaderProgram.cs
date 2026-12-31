// https://en.wikipedia.org/wiki/Wikipedia:Database_download#XML_schema

namespace WikiLoader
{
    using System;
    using System.Collections.Generic;
    using System.IO;
    using System.Text;
    using System.Threading;
    using WikiLoaderEngine;

    internal class WikiLoaderProgram : IXmlDumpParserProgress
    {
        private static bool sigintReceived = false;

        private readonly DatabasePump pump;

        private long previousPendingRevisionCount = -1;

        private long noUpdatePagesCount = 0;

        // position percentage last time we reported it
        private string? lastPositionPercent = null;

        private int totalRevisionsAdded = 0;
        private int totalTextAdded = 0;
        private int totalUsersAdded = 0;

        internal WikiLoaderProgram()
        {
            this.pump = new DatabasePump();
            DatabasePump.TestConnection();

            Console.CancelKeyPress += (sender, e) =>
            {
                e.Cancel = true;
                WikiLoaderProgram.sigintReceived = true;
                Console.WriteLine("CTRL+C received! Shutting down ...");
            };
        }

        public void FileProgress(long position, long length, bool skipping)
        {
            lock (this)
            {
                string positionPercent = $"{(position * 100.0) / length:##0.0000}";
                if (this.lastPositionPercent == null || !positionPercent.Equals(this.lastPositionPercent))
                {
                    if (skipping)
                        Console.WriteLine($"Skipped: {position} / {length}: {(position * 100.0) / length:##0.0000}");
                    else
                    {
                        Console.BackgroundColor = ConsoleColor.DarkBlue;
                        Console.Write($"{position} / {length}: {(position * 100.0) / length:##0.0000}");
                        Console.ResetColor();
                        Console.WriteLine();
                    }

                    this.lastPositionPercent = positionPercent;
                }
            }
        }

        public void CompletedPage(string pageName, int usersAdded, int usersExist, int revisionsAdded, int revisionsExist, int textAdded, long timeMilliseconds)
        {
            lock (this)
            {
                totalTextAdded += textAdded;

                if (revisionsAdded != 0 || usersAdded != 0)
                {
                    if (this.noUpdatePagesCount > 0)
                        Console.WriteLine($"{this.noUpdatePagesCount} pages with no updates");
                    /*
                    Console.Write(
                        $"[[{pageName}]]\n" +
                        $"   {revisionsAdded} revisions added, {revisionsExist} revisions exist\n" +
                        $"   {usersAdded} users added, {usersExist} users exist\n" +
                        $"   {timeMilliseconds} milliseconds\n");
                    */
                    Console.Write($"[[{pageName}]]\n" +
                        $"   {timeMilliseconds} ms, {revisionsAdded} revisions added {revisionsExist} exist; {usersAdded} users added {usersExist} exist, {textAdded} text added\n");

                    this.noUpdatePagesCount = 0;

                    this.totalRevisionsAdded += revisionsAdded;
                    this.totalUsersAdded += usersAdded;
                }
                else
                {
                    this.noUpdatePagesCount += 1;
                }
            }
        }

        public void BackPressurePulse(long running, long queued, long pendingRevisions, long queuedRevisions, long queuedTextRevisions, IDictionary<IWorkItemDescription, bool> runningSet)
        {
            StringBuilder builder = new ($"Back pressure: {running} running, {queued} queued items, {queuedRevisions} queued revisions, {pendingRevisions} pending revisions, {queuedTextRevisions} queued text revisions");
            if (previousPendingRevisionCount != -1)
            {
                long delta = pendingRevisions - this.previousPendingRevisionCount;
                builder.Append($" ({delta:+#;-#;0})");
            }

            builder.Append(Environment.NewLine);

            /*
            lock (runningSet)
            {
                foreach (var wii in runningSet.Keys)
                {
                    builder.Append($"   {wii.ObjectName} ({wii.ObjectState}): [[{wii.ObjectTarget}]] : {wii.RemainingRevisionCount} revisions remaining of {wii.RevisionCount}\n");
                }
            }
            */

            lock (this)
            {
                // Console.ForegroundColor = ConsoleColor.Yellow;
                Console.Write(builder.ToString());
            }

            previousPendingRevisionCount = pendingRevisions;
        }

        internal static void SetupThreadPool()
        {
            ThreadPool.GetMaxThreads(out int workerThreads, out int completionPortThreads);
            Console.WriteLine($"Thread pool has {workerThreads} worker threads and {completionPortThreads} completion port threads");
            // ThreadPool.SetMaxThreads(32, 1);
            // Console.WriteLine("No change was made");
            // ThreadPool.GetMaxThreads(out workerThreads, out completionPortThreads);
            // Console.WriteLine($"Thread pool now has {workerThreads} worker threads and {completionPortThreads} completion port threads");
        }

        private static void Main(string[] args)
        {
            // string fileName = @"v:\wiki\202411\history\uncompressed\enwiki-20241101-stub-meta-history27.xml";
            // string fileName = @"\\cedar\g$\wiki\20260201\pages\unpacked\enwiki-20260201-pages-meta-current14.xml-p13159683p14324602";
            // string fileName = @"f:\wiki\20240701\history\unzipped\enwiki-20240701-stub-meta-history27.xml";
            // string fileName = @"f:\wiki\20240701\current\unzipped\enwiki-20240701-pages-meta-current2.xml-p41243p151573";


            // string fileName = @"\\cedar\g$\wiki\20260201\pages\unpacked\enwiki-20260201-pages-meta-current2.xml-p41243p151573";
            // string fileName = @"\\cedar\g$\wiki\20261001\pages\unpacked\enwiki-20261001-pages-meta-current9.xml-p2936261p4045402";
            // string fileName = @"\\cedar\g$\wiki\20261001\pages\unpacked\enwiki-20261001-pages-meta-current10.xml-p4045403p5399366";
            // string fileName = @"\\cedar\g$\wiki\20261001\pages\unpacked\enwiki-20261001-pages-meta-current27.xml-p83475910p84442245";
            string fileName = @"\\cedar\g$\wiki\20261201\pages\unpacked\enwiki-2026-12-01-p58025251p62720889.xml";

            // here are the first files of each of the 2026 dumps we have; this sequence is good for testing the diffs
            // string fileName = @"\\cedar\g$\wiki\20260201\pages\unpacked\enwiki-20260201-pages-meta-current1.xml-p1p41242";
            // string fileName = @"\\cedar\g$\wiki\20261001\pages\unpacked\enwiki-20261001-pages-meta-current1.xml-p1p41242";
            // string fileName = @"\\cedar\g$\wiki\20261201\pages\unpacked\enwiki-2026-12-01-p10p1102213.xml";

            bool checkFilesMode = false;

            for (int i = 0; i < args.Length; i++)
            {
                if (args[i].StartsWith("--"))
                {
                    checkFilesMode = true;
                }
                else
                {
                    fileName = args[i];
                }
            }


            if (checkFilesMode)
            {
                CheckFiles(fileName);
            }
            else
            {
                WikiLoaderProgram p = new();
                p.Run(fileName);
            }
        }


        private static void CheckFiles(string fileName)
        {
            Console.WriteLine("Check files mode!");
            Console.WriteLine(fileName);

            var files = Directory.EnumerateFiles(fileName, "*.*", SearchOption.TopDirectoryOnly);
            foreach (string currentFile in files)
            {
                if (!DatabasePump.PreviouslyLoaded(currentFile))
                    Console.WriteLine($"   {currentFile}: {Path.GetFileName(currentFile)}");
            }
        }


        private void Run(string fileName)
        {
            SetupThreadPool();

            string result = "Unknown exception!";
            try
            {
                this.pump.StartRun(fileName);
                this.Parse(fileName);
                if (sigintReceived)
                    result = "Canceled";
                else
                    result = "Success";
            }
            catch (LoaderException x)
            {
                 result = x.Message;
            }
            catch (Exception x)
            {
                result = x.Message;
                throw;
            }
            finally
            {
                Console.WriteLine(result);
                this.pump.CompleteRun(result);
            }
        }

        bool forceLoading = true;

        private void Parse(string fileName)
        {
            FileStream s = File.OpenRead(fileName);

            long skipPosition = 0;

            //TODO: add a command-line option for forceLoading
            if (!forceLoading)
            {
                skipPosition = pump.DetermineSkipPosition(fileName);
            }
            else
            {
                Console.WriteLine("WARNING! Force loading mode: not checking previous runs, not skipping");
            }

            XmlDumpParser xdp = new (s, this.pump, skipPosition, this);

            while (xdp.Read())
            {
                xdp.Work();
                if (sigintReceived)
                    xdp.Interrupt();
            }

            // wait for the pump to complete before spewing stats
            this.pump.WaitForComplete();

            // done, spew stats!
            Console.WriteLine();
            Console.WriteLine("Data read:");
            Console.WriteLine($"   {xdp.TotalPages} total pages read, {this.pump.InsertedPages()} inserted");
            Console.WriteLine($"   {xdp.TotalRevisions} total revisions read");
            Console.WriteLine($"   {xdp.TotalMinorRevisions} total minor revisions read");
            Console.WriteLine($"   {xdp.ContributorCount} distinct contributors found");

            Console.WriteLine();
            Console.WriteLine("Data written:");
            Console.WriteLine($"   {totalRevisionsAdded} total revisions added");
            Console.WriteLine($"   {totalUsersAdded} total users added");
            Console.WriteLine($"   {totalTextAdded} total text added");

            Console.WriteLine();
            Console.WriteLine("Summary stats:");
            Console.WriteLine($"   Longest comment is {xdp.LargestCommentLength}: {xdp.LargestComment}");
            Console.WriteLine($"   Longest text is {xdp.LargestArticleTextLength}");


            foreach (NamespaceInfo ns in xdp.NamespaceMap.Values)
                Console.WriteLine($"{ns.PageCount},{ns.Name}");
        }
    }
}
