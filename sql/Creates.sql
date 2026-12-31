
-- the User table tracks registered users.
CREATE TABLE [dbo].[User](
	[UserID] [bigint] NOT NULL,
	[UserName] [nvarchar](255) NULL,
	[RunID] [bigint] NULL,
 CONSTRAINT [User_PK] PRIMARY KEY CLUSTERED 
(
	[UserID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = ON) ON [PRIMARY]
) ON [PRIMARY]
GO

CREATE /* UNIQUE */ INDEX User_AK ON [User] (UserName) ON [PRIMARY];

-- A namespace is a grouping of pages. Normal pages are in the main namespace, and other
-- namespaces include Talk for conversations about a page, User for user vanity pages, and 
-- Template for a system of templates that can be invoked when rendering any page.
CREATE TABLE [dbo].[Namespace](
	[NamespaceID] [int] NOT NULL,
	[NamespaceName] [nvarchar](80) NULL,
 CONSTRAINT [Namespace_PK] PRIMARY KEY CLUSTERED 
(
	[NamespaceID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
) ON [PRIMARY]
GO

CREATE UNIQUE INDEX Namespace_AK ON [Namespace] (NamespaceName);


-- A Page is a particular topic in a namespace. It has an ID and a name. Since
-- it might be a redirect, a flag is here to indicate that, and if it is a
-- redirect, the title of the page it redirects to is stored. Note that page names
-- do include the namespace prefix, so a page in the main namespace might be
-- "Main Page" and a page in the User namespace might be "User:Example".
-- The RunID is the ID of the run that created this page. If it is NULL,
-- then the page was created before RunID lineage was tracked.
CREATE TABLE [dbo].[Page](
	[NamespaceID] [int] NOT NULL,
	[PageID] [bigint] NOT NULL,
	[PageName] [nvarchar](265) NOT NULL,
	[RedirectTitle] [nvarchar](265) NULL,
	[RunID] [bigint] NULL,
 CONSTRAINT [Page_PK] PRIMARY KEY CLUSTERED 
(
	[PageID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
) ON [PRIMARY]
GO

ALTER TABLE [dbo].[Page]  WITH CHECK ADD  CONSTRAINT [FK_Page_Namespace] FOREIGN KEY([NamespaceID])
REFERENCES [dbo].[Namespace] ([NamespaceID])
ON UPDATE CASCADE
ON DELETE CASCADE
GO

ALTER TABLE [dbo].[Page] CHECK CONSTRAINT [FK_Page_Namespace]
GO

CREATE INDEX Page_Space_Title ON [Page] (NamespaceID, PageName) ON [PRIMARY];



-- A PageRevision is a revision of a particular page, written by some certain user
-- and made available at a certain time. Users can anonymously edit, in which case
-- the IP address of the editor is recorded and ContributorID is NULL.
--
-- An edit can be "minor" or not, an arbitrary flag set by the contributor at the
-- time their edits are saved.
--
-- A particular revision might be permanently deleted (for copyvio or harassment,
-- for example) and might not have visible text. Users might be flagged as deleted
-- here, too.
CREATE TABLE [dbo].[PageRevision](
	[NamespaceID] [int] NOT NULL,
	[PageID] [bigint] NOT NULL,
	[PageRevisionID] [bigint] NOT NULL,
	[ParentPageRevisionID] [bigint] NOT NULL,
	[RevisionWhen] [datetime] NOT NULL,
	[ContributorID] [bigint] NULL,
	[IPAddress] [varchar](39) NULL,
	[Comment] [nvarchar](1000) NULL,
	[TextAvailable] [bit] NOT NULL,
	[IsMinor] [bit] NOT NULL,
	[ArticleTextLength] [int] NOT NULL,
	[TextDeleted] [bit] NOT NULL,
	[UserDeleted] [bit] NOT NULL,
	[RunID] [bigint] NULL,
PRIMARY KEY CLUSTERED 
(
	[PageRevisionID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = ON) ON [SPAN]
) ON [SPAN]
GO

ALTER TABLE [dbo].[PageRevision]  WITH CHECK ADD  CONSTRAINT [FK_PageRevision_Namespace] FOREIGN KEY([NamespaceID])
REFERENCES [dbo].[Namespace] ([NamespaceID])
ON UPDATE NO ACTION
ON DELETE NO ACTION
GO

ALTER TABLE [dbo].[PageRevision]  WITH CHECK ADD  CONSTRAINT [FK_PageRevision_Page] FOREIGN KEY([PageID])
REFERENCES [dbo].[Page] ([PageID])
ON UPDATE CASCADE
ON DELETE CASCADE
GO

-- FK to itself for the recursive relationship.
ALTER TABLE [PageRevisionText]
WITH CHECK ADD  CONSTRAINT [FK_BasePageRevision] FOREIGN KEY([NamespaceID], [PageID], [BasePageRevisionID])
REFERENCES [dbo].[PageRevisionText] ([NamespaceID], [PageID], [PageRevisionID])
GO

CREATE INDEX PageRevision_When ON PageRevision(RevisionWhen) ON [SPAN];
CREATE INDEX PageRevision_PageID_When ON PageRevision(PageID, RevisionWhen) ON [SECONDARY];
CREATE INDEX PageRevision_Contributor_When ON PageRevision(ContributorID, RevisionWhen) ON [SECONDARY];


-- compression types used in the PageRevisionText table.
-- these indicate the format of the Payload column, which might be plaintext or a diff from a previous revision.

CREATE TABLE CompressionType
(
	[CompressionTypeID] int NOT NULL,
	[CompressionType] VARCHAR(2550) NOT NULL,
	CONSTRAINT [CompressionType_PK] PRIMARY KEY CLUSTERED 
	(
	[CompressionTypeID] ASC
) WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = ON) ON [SECONDARY]
);

INSERT INTO CompressionType (CompressionTypeID, CompressionType) VALUES
	(0, 'Plaintext UTF16'),
	(1, 'VCDIFF difference');

-- index by RunID
CREATE INDEX [PageRevisionText_RunID] ON [PageRevisionText](RunID);


-- PageRevisionText holds actual texts of some articles. A row is expected
-- here if the TextAvailable column in the PageRevision table is not zero.

DROP TABLE [PageRevisionText]
CREATE TABLE [dbo].[PageRevisionText](
	[NamespaceID] [int] NOT NULL,
	[PageID] [bigint] NOT NULL,
	[PageRevisionID] [bigint] NOT NULL,
	[RunID] [bigint] NULL,
	[ComputedPayloadLenBytes]  AS (LEN([Payload])) PERSISTED,
	[CompressionTypeID] int NOT NULL,
    [UncompressedSizeChars] int NOT NULL,
	[BasePageRevisionID] [bigint] NULL,
    [ContentHash] BINARY(20) NOT NULL,

	-- might be text, or might be a diff depending on CompressionType
    [Payload] VARBINARY(MAX)  NOT NULL
 CONSTRAINT [PageRevisionText_PK] PRIMARY KEY CLUSTERED 
(
	[NamespaceID] ASC, [PageID] ASC, [PageRevisionID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [SECONDARY]
) ON [SECONDARY] TEXTIMAGE_ON [SSDTEXTGROUP]
GO

ALTER TABLE [dbo].[PageRevisionText]  WITH CHECK ADD  CONSTRAINT [FK_PageRevisionText_CompressionType] FOREIGN KEY([CompressionTypeID])
REFERENCES [dbo].[CompressionType] ([CompressionTypeID])
GO

ALTER TABLE [dbo].[PageRevisionText]  WITH CHECK ADD  CONSTRAINT [FK_PageRevisionText_Namespace] FOREIGN KEY([NamespaceID])
REFERENCES [dbo].[Namespace] ([NamespaceID])
GO

ALTER TABLE [dbo].[PageRevisionText] CHECK CONSTRAINT [FK_PageRevisionText_Namespace]
GO

ALTER TABLE [dbo].[PageRevisionText]  WITH CHECK ADD  CONSTRAINT [FK_PageRevisionText_Page] FOREIGN KEY([PageID])
REFERENCES [dbo].[Page] ([PageID])
GO

ALTER TABLE [dbo].[PageRevisionText] CHECK CONSTRAINT [FK_PageRevisionText_Page]
GO


-- indexes that help with article length-based searches
CREATE INDEX [PageRevisionText_AKLEN] ON [PageRevisionText](NamespaceID, PageID, UncompressedSizeChars);
CREATE INDEX [PageRevisionText_AK2LEN] ON [PageRevisionText](NamespaceID, UncompressedSizeChars) INCLUDE (PageID, PageRevisionID);



-- A Run is an instance of any read-write application using this database. An entry in
-- Run must be made to identify application instances so they can log their work in the
-- Activity table.
CREATE TABLE [dbo].[Run](
	[RunID] [bigint] IDENTITY(1,1) NOT NULL,
	[HostName] [varchar](256) NOT NULL,
	[ProcID] [bigint] NOT NULL,
	[SourceFileName] [varchar](245) NOT NULL,
	[SourceFileSize] [bigint] NOT NULL,
	[SourceFileTimestamp] [datetime] NOT NULL,
	[StartTime] [datetime] NOT NULL,
	[EndTime] [datetime] NULL,
	[Result] [varchar](1024) NULL,
 CONSTRAINT [Run_PK] PRIMARY KEY CLUSTERED 
(
	[RunID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [SECONDARY]
) ON [SECONDARY]
GO


-- With the Run table in place, we wan track the linage of Pages and PageRevisions.
-- Now we create the FK relationships to RunID in the Page and PageRevision tables.
ALTER TABLE [dbo].[Page]  WITH CHECK ADD  CONSTRAINT [FK_Page_Run] FOREIGN KEY([RunID])
REFERENCES [dbo].[Run] ([RunID])
ON UPDATE NO ACTION
ON DELETE NO ACTION
GO

ALTER TABLE [dbo].[PageRevision]  WITH CHECK ADD  CONSTRAINT [FK_PageRevision_Run] FOREIGN KEY([RunID])
REFERENCES [dbo].[Run] ([RunID])
ON UPDATE NO ACTION
ON DELETE NO ACTION
GO


-- Set up an FK to Runs from the [User] table, too
ALTER TABLE [dbo].[User]  WITH CHECK ADD  CONSTRAINT [FK_User_Run] FOREIGN KEY([RunID])
REFERENCES [dbo].[Run] ([RunID])
ON UPDATE NO ACTION
ON DELETE NO ACTION
GO


-- Progress made in a run so far. This is updated when a run crashes or is interrupted, and 
-- used when that run is retried so that data can be skipped until the point the file was read.
CREATE TABLE RunProgress
(
	RunID BIGINT CONSTRAINT RunProgress_PK PRIMARY KEY CLUSTERED,
	ReportTime DATETIME NOT NULL,
	FilePosition BIGINT NOT NULL,
	PageID BIGINT NOT NULL,
);

ALTER TABLE [dbo].[RunProgress]  WITH CHECK ADD  CONSTRAINT [FK_RunProgress_Run] FOREIGN KEY([RunID])
REFERENCES [dbo].[Run] ([RunID])
ON UPDATE CASCADE
ON DELETE CASCADE
GO


-- The Activity table logs write actions taken by an application that works this database.
-- Actions are related to Runs. This table isn't used aggressively because it is too 
-- expensive and large to maintain.
--REVIEW: remove it and find some other logging solution
CREATE TABLE [dbo].[Activity](
	[RunID] [bigint] NOT NULL,
	[ActivityID] [bigint] IDENTITY(1,1) NOT NULL,
	[ThreadID] [bigint] NOT NULL,
	[Activity] [varchar](40) NOT NULL,
	[StartTime] [datetime] NOT NULL,
	[TargetNamespace] [int] NULL,
	[TargetPageID] [bigint] NULL,
	[WorkCount] [bigint] NULL,
	[CompletedCount] [bigint] NULL,
	[EndTime] [datetime] NULL,
	[DurationMillis] [bigint] NULL,
	[Result] [varchar](1024) NULL,
 CONSTRAINT [Activity_PK] PRIMARY KEY CLUSTERED 
(
	[RunID] ASC,
	[ActivityID] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [SECONDARY]
) ON [SECONDARY]
GO

CREATE UNIQUE INDEX Activity_AK ON [Activity] (ActivityID);

ALTER TABLE [dbo].[Activity]  WITH CHECK ADD  CONSTRAINT [FK_Activity_Run] FOREIGN KEY([RunID])
REFERENCES [dbo].[Run] ([RunID])
ON UPDATE CASCADE
ON DELETE CASCADE
GO

ALTER TABLE [dbo].[Activity]  WITH CHECK ADD  CONSTRAINT [FK_Activity_Namespace] FOREIGN KEY([TargetNamespace])
REFERENCES [dbo].[Namespace] ([NamespaceID])
ON UPDATE CASCADE
ON DELETE CASCADE
GO



-- Used by tests in the WikiASTParser project

CREATE TABLE ParserTestingResults
(
	NamespaceID INT,
	PageID BIGINT,
	PageRevisionID BIGINT,
	TestResult INT NOT NULL,
	LastTestWhen DATETIME,
	CONSTRAINT ParserTesting_PK 
		PRIMARY KEY CLUSTERED (NamespaceID, PageID, PageRevisionID)
);


