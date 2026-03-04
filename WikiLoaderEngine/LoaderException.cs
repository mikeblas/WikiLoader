
namespace WikiLoaderEngine
{
    using System;

    public class LoaderException : Exception
    {
        public LoaderException(string message)
            : base(message)
        {
        }
    }
}
