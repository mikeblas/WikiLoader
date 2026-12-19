
-- histogram of edit comment lengths
;
WITH Bounds AS (
	SELECT value AS LowerBound, value+99 as UpperBound
	FROM GENERATE_SERIES(0, 2000, 100)
)
SELECT B.LowerBound, B.UpperBound, COUNT(PageRevisionID) AS EditCount
FROM Bounds AS B
JOIN PageRevision AS PR
ON LEN(PR.Comment) BETWEEN B.Lowerbound AND B.UpperBound
GROUP BY B.LowerBound, B.UpperBound
ORDER BY B.LowerBound, B.UpperBound;






-- histogram of article lengths
;
WITH Bounds AS (
	SELECT value AS LowerBound, value+511 as UpperBound
	FROM GENERATE_SERIES(0, 4*1024*1024, 512)
)
SELECT B.LowerBound, B.UpperBound, COUNT(ComputedArticleTextLen) AS ArticleCount
FROM Bounds AS B
JOIN PageRevisionText AS PRT
ON PRT.ComputedArticleTextLen BETWEEN B.Lowerbound AND B.UpperBound
GROUP BY B.LowerBound, B.UpperBound
ORDER BY B.LowerBound, B.UpperBound;




