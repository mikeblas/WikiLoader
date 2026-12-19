

SELECT *, CASE WHEN CompressionTypeID = 0 THEN CAST(Payload AS NVARCHAR(MAX)) ELSE NULL END AS KeyFramePayload
FROM PageRevisionText

sp_help PageRevisionText



SELECT *, CASE WHEN CompressionTypeID = 0 THEN CAST(Payload AS NVARCHAR(MAX)) ELSE NULL END AS KeyFramePayload
FROM PageRevisionText
WHERE CompressionTypeID  = 1


SELECT *, CASE WHEN CompressionTypeID = 0 THEN CAST(Payload AS NVARCHAR(MAX)) ELSE NULL END AS KeyFramePayload, LEN(Payload)
FROM PageRevisionText
WHERE CompressionTypeID  = 1

SELECT *, CASE WHEN CompressionTypeID = 0 THEN CAST(Payload AS NVARCHAR(MAX)) ELSE NULL END AS KeyFramePayload
FROM PageRevisionText
WHERE PageID = 54 AND NamespaceID = 0



select count(*) from PageRevisionText


-- 
--  TODO
--

-- create an index on RunID
-- create an FK from BasePageRevisionID to PageRevisionID

-- write a recursive CTE to crawl back throug the BasePageRevisionID links

-- why isn't TextAvailable bein marked correctly?



SELECT *
  FROM PageRevisionText AS PRT
LEFT JOIN PageRevision AS PR
ON PR.NamespaceID = PRT.NamespaceID
 AND PR.PageID = PRT.PageID
 AND PR.PageRevisionID = PRT.PageRevisionID
ORDER BY TextAvailable

-- where PR.NamespaceID IS NULL


SELECT * FROM PageRevisionText
WHERE CompressionTypeID = 1



SELECT NamespaceID, PageID, MAX(PageRevisionID) AS NewestRevisionID
  FROM PageRevisionText
 WHERE CompressionTypeID = 1
 GROUP BY NamespaceID, PageID


SELECT DiffPRT.ContentHash, DiffPRT.Payload, SourcePRT.ContentHash, SourcePRT.Payload
  FROM PageRevisionText AS DiffPRT
  JOIN PageRevisionText AS SourcePRT
     ON SourcePRT.NamespaceID = DiffPRT.NamespaceID
     AND SourcePRT.PageID = DiffPRT.PageID
     AND SourcePRT.PageRevisionID = DiffPRT.BasePageRevisionID
 WHERE DiffPRT.NamespaceID = 0 AND DiffPRT.PageID = 20889 AND DiffPRT.PageRevisionID = 1336005934




select *, CAST(Payload AS NVARCHAR(MAX))
from PageRevisionText
WHERE NamespaceID = 0 AND PageID = 20158 AND PageRevisionID = 1375307044


TRUNCATE TABLE PageRevisionText;