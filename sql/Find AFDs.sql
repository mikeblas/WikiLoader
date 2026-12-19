

-- this does a prety good job of finding AFDs and closing dates
-- get tripped up by moved articles, no sure how that can be hepled
-- doesn't always find closing dates
-- duplicate entries for some aricles
select Comment, P.PageName, RevisionWhen, 
(SELECT MAX(RevisionWhen) AS ClosedWhen FROM PageRevision PRAFD WHERE comment LIKE '%CLOS%'
AND PRAFD.NamespaceID = 4 AND PRAFD.PageID = (SELECT pageID from Page where NamespaceID = 4 AND PageNAme = 'Wikipedia:Articles for deletion/' + P.PageName)
GROUP BY NamespaceID, PageID) AS ClosedWhen
  from PageRevision
  join page P on P.pageid = PageRevision.Pageid and P.NamespaceID = PageRevision.NamespaceID
   WHERE RevisionWhen >= '2006-09-01' and RevisionWhen <= '2015-07-31'
     AND ContributorID = (SELECT UserID FROM [User] where username = 'mikeblas')
     AND comment like '%afd%' and comment not like '/*%'
     AND pagerevision.namespaceid = 0
ORDER BY RevisionWhen;







