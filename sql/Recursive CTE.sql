use wikipedia;


SET STATISTICS IO, TIME ON;


0	12	3	1387138923

DECLARE @NamespaceID INT = 0;
DECLARE @PageID BIGINT = 12;
DECLARE @PageRevisionID BIGINT = 1387138923;


WITH RevisionChain AS
(
    -- Anchor: starting revision
    SELECT TOP 1
        NamespaceID,
        PageID,
        PageRevisionID,
        ContentHash,
        CompressionTypeID,
        BasePageRevisionID,
        Payload,
        RunID,
        ComputedPayloadLenBytes,
        0 AS Depth
    FROM PageRevisionText
    WHERE PageRevisionID <= @PageRevisionID
    AND NamespaceID = @NamespaceID AND PageID = @PageID
    ORDER BY PageRevisionID DESC

    UNION ALL

    -- Recursive member: follow the base revision
    SELECT
        p.NamespaceID,
        p.PageID,
        p.PageRevisionID,
        p.ContentHash,
        p.CompressionTypeID,
        p.BasePageRevisionID,
        p.Payload,
        p.RunID,
        p.ComputedPayloadLenBytes,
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




select * from 
PageRevisionText
WHERE NamespaceID = 0
AND PageID = 12
ORDER BY PageRevisionID



AND PageRevisionID = 1334711172

select * from 
PageRevisionText
WHERE NamespaceID = 0
AND PageID = 23478
AND PageRevisionID = 1379241939



        SELECT NamespaceID, PageID, MAX(PageRevisionID) AS NewestRevisionID, COUNT(1)
        FROM PageRevisionText
        WHERE CompressionTypeID = 1
    GROUP BY NamespaceID, PageID