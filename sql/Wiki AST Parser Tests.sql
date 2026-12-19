use wikipedia;
set statistics io, time on;

SELECT TOP 100 PRT.NamespaceID, PRT.PageRevisionID, PRT.PageID
  from PageRevisionText AS PRT
  JOIN PageRevision AS PR 
       ON PR.NamespaceID = PRT.NamespaceID
		AND PR.PageRevisionID = PRT.PageRevisionID
		AND PR.NamespaceID = 0
  LEFT OUTER JOIN ParserTestingResults AS PTR
       ON PTR.NamespaceID = PR.NamespaceID
	   AND PTR.PageID = PR.PageID
	   AND PTR.PageRevisionID = PR.PageRevisionID
WHERE CHARINDEX('#REDIRECT', ArticleText) = 0
 AND PTR.NamespaceID IS NULL
 AND ComputedArticleTextLen > 5000


 SELECT TOP 100 PRT.NamespaceID, PRT.PageRevisionID, PRT.PageID
  from PageRevisionText AS PRT
  JOIN PageRevision AS PR 
       ON PR.NamespaceID = PRT.NamespaceID
		AND PR.PageRevisionID = PRT.PageRevisionID
		AND PR.NamespaceID = 0
  LEFT OUTER JOIN ParserTestingResults AS PTR
       ON PTR.NamespaceID = PR.NamespaceID
	   AND PTR.PageID = PR.PageID
	   AND PTR.PageRevisionID = PR.PageRevisionID
WHERE PTR.NamespaceID IS NULL
 AND ComputedArticleTextLen > 10000

 sp_help pagerevisiontext


 select * from pagerevision
 where namespaceid = 0 AND pageID= 9967379 and pagerevisionid= 1189619840

 select * from page
where namespaceid = 0 AND pageID= 36357

0, , 1326203331


select *
  from PageRevision AS PR
  JOIN Page AS P 
       ON P.PageID = PR.PageID
	   AND P.NamespaceID = PR.NamespaceID
WHERE PR.NamespaceID = 0
 AND PR.PageID = 14933760
 AND PR.PageRevisionID = 1276648314


SELECT P.PageName, RevisionWhen, PTR.NamespaceID, PTR.PageID, PTR.PageRevisionID, PTR.TestResult, RevisionWhen, Comment
  FROM ParserTestingResults AS PTR
  JOIN Page AS P
       ON P.PageID = PTR.PageID
	      AND P.NamespaceID = PTR.NamespaceID
  JOIN PageRevision AS PR
       ON PR.PageID = PTR.PageID
	      AND PR.NamespaceID = PTR.NamespaceID
		  AND PR.PageRevisionID = PTR.PageRevisionID
 WHERE TestResult != 0




SELECT P.PageName, PTR.NamespaceID, PTR.PageID, PTR.PageRevisionID, PTR.TestResult
  FROM ParserTestingResults AS PTR
  JOIN Page AS P
       ON P.PageID = PTR.PageID
	      AND P.NamespaceID = PTR.NamespaceID
  JOIN PageRevision AS PR
       ON PR.PageID = PTR.PageID
	      AND PR.NamespaceID = PTR.NamespaceID
		  AND PR.PageRevisionID = PR.PageRevisionID
 WHERE TestResult != 0


SELECT NamespaceID, PageID, PageRevisionID
FROM ParserTestingResults AS PTR
WHERE TestResult != 0

sp_help ParserTestingResults

ALTER TABLE ParserTestingResults ALTER COLUMN NamespaceID INT

select * from ParserTEstingResults



