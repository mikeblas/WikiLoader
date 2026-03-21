namespace WikiLoaderEngine
{
    public interface IInsertableProgress
    {
        void AddPendingRevisions(int count);

        void CompletePendingRevisions(int count);

        void InsertedPages(int count);

        void InsertedUsers(int count);

        void InsertedRevisions(int count);
    }
}
