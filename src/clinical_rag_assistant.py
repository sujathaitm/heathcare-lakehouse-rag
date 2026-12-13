"""LangChain RAG Clinical Formulary Assistant using FAISS vector retrieval."""
import os
from langchain.text_splitter import RecursiveCharacterTextSplitter
from langchain_community.document_loaders import TextLoader
from langchain_community.embeddings import FakeEmbeddings
from langchain_community.vectorstores import FAISS
from langchain_openai import ChatOpenAI
from langchain.chains import RetrievalQA


def build_formulary_index(policy_path: str = "data/formulary_policy.md") -> FAISS:
    loader = TextLoader(policy_path, encoding="utf-8")
    docs = loader.load()
    splitter = RecursiveCharacterTextSplitter(chunk_size=400, chunk_overlap=50)
    chunks = splitter.split_documents(docs)

    if os.getenv("OPENAI_API_KEY"):
        from langchain_openai import OpenAIEmbeddings
        embeddings = OpenAIEmbeddings()
    else:
        embeddings = FakeEmbeddings(size=1536)

    return FAISS.from_documents(chunks, embeddings)


def query_formulary(question: str) -> str:
    vectorstore = build_formulary_index()
    retriever = vectorstore.as_retriever(search_kwargs={"k": 2})

    if not os.getenv("OPENAI_API_KEY"):
        matched = retriever.get_relevant_documents(question)
        return "\n---\n".join(doc.page_content for doc in matched)

    llm = ChatOpenAI(model="gpt-4o-mini", temperature=0)
    qa_chain = RetrievalQA.from_chain_type(llm=llm, chain_type="stuff", retriever=retriever)
    return qa_chain.invoke({"query": question})["result"]


if __name__ == "__main__":
    print(query_formulary("What are the prior authorization and step therapy rules for Ozempic?"))
