import time
import hashlib
import math
import json
import re
import logging
from typing import Optional, List, Dict, Any, Set
from collections import Counter
import redis.asyncio as redis

from app.config import settings
from app.schemas.search import (
    SearchRequest,
    SearchResponse,
    SearchResult,
    SearchMetadata,
    SourcePolicy,
)
from app.utils.logging import get_logger

logger = get_logger(__name__)

STOP_WORDS: Set[str] = {
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from",
    "has", "he", "in", "is", "it", "its", "of", "on", "that", "the",
    "to", "was", "were", "will", "with", "the", "this", "but", "they",
    "have", "had", "what", "when", "where", "who", "which", "why", "how",
    "all", "each", "every", "both", "few", "more", "most", "other", "some",
    "such", "no", "nor", "not", "only", "own", "same", "so", "than", "too",
    "very", "can", "just", "should", "now", "or", "if", "then", "else"
}

ABBREVIATIONS: Set[str] = {
    "mr", "mrs", "ms", "dr", "prof", "sr", "jr", "vs", "etc", "inc",
    "ltd", "corp", "co", "eg", "ie", "al", "st", "ave", "blvd"
}


class SearchService:
    def __init__(self, redis_client: Optional[redis.Redis] = None) -> None:
        self.redis: Optional[redis.Redis] = redis_client
        self.cache_ttl: int = settings.search_cache_ttl
        self.simulated_index: List[Dict[str, Any]] = self._build_simulated_index()
        self._document_frequencies: Dict[str, int] = self._compute_document_frequencies()
        self._total_documents: int = len(self.simulated_index)
    
    def _build_simulated_index(self) -> List[Dict[str, Any]]:
        return [
            {
                "url": "https://techcrunch.com/2024/ai-startups-funding",
                "title": "AI Startups Raised Record Funding in 2024",
                "domain": "techcrunch.com",
                "content": "The artificial intelligence startup ecosystem saw unprecedented investment in 2024, with total funding reaching $50 billion globally. Major players including OpenAI, Anthropic, and newer entrants secured significant rounds. The trend shows no signs of slowing as enterprises increasingly adopt AI solutions.",
                "keywords": ["ai", "startup", "funding", "investment", "venture capital"]
            },
            {
                "url": "https://bloomberg.com/markets/tech-earnings-q4",
                "title": "Tech Giants Report Strong Q4 Earnings",
                "domain": "bloomberg.com",
                "content": "Major technology companies exceeded analyst expectations in Q4 earnings reports. Cloud computing revenue showed particularly strong growth, with Microsoft Azure and Amazon AWS leading the charge. Apple's services division also contributed to the positive results.",
                "keywords": ["tech", "earnings", "cloud", "microsoft", "amazon", "apple"]
            },
            {
                "url": "https://arxiv.org/papers/transformer-architectures",
                "title": "Advances in Transformer Architectures",
                "domain": "arxiv.org",
                "content": "Recent research has produced significant improvements in transformer model efficiency. New attention mechanisms reduce computational complexity while maintaining accuracy. These advances enable deployment of larger models on commodity hardware.",
                "keywords": ["transformer", "machine learning", "attention", "neural network", "research"]
            },
            {
                "url": "https://github.com/trending/python",
                "title": "Trending Python Repositories",
                "domain": "github.com",
                "content": "The Python ecosystem continues to evolve with new frameworks for web development, data science, and machine learning. FastAPI has emerged as a popular choice for building APIs, while PyTorch maintains dominance in research applications.",
                "keywords": ["python", "programming", "fastapi", "pytorch", "open source"]
            },
            {
                "url": "https://stackoverflow.com/questions/async-python",
                "title": "Best Practices for Async Python",
                "domain": "stackoverflow.com",
                "content": "Asynchronous programming in Python using asyncio requires understanding of coroutines, event loops, and proper error handling. Common pitfalls include blocking the event loop and improper resource management.",
                "keywords": ["python", "async", "asyncio", "programming", "concurrency"]
            },
            {
                "url": "https://docs.python.org/3/library/asyncio.html",
                "title": "Python asyncio Documentation",
                "domain": "docs.python.org",
                "content": "The asyncio module provides infrastructure for writing single-threaded concurrent code using coroutines, multiplexing I/O access over sockets and other resources, running network clients and servers, and other related primitives.",
                "keywords": ["python", "asyncio", "documentation", "async", "coroutines"]
            },
            {
                "url": "https://medium.com/startup-guide-fundraising",
                "title": "Complete Guide to Startup Fundraising",
                "domain": "medium.com",
                "content": "Raising capital for your startup requires preparation, networking, and persistence. This guide covers everything from creating a pitch deck to negotiating term sheets. Understanding investor expectations is crucial for success.",
                "keywords": ["startup", "fundraising", "venture capital", "pitch", "investment"]
            },
            {
                "url": "https://hbr.org/enterprise-ai-adoption",
                "title": "Enterprise AI Adoption Strategies",
                "domain": "hbr.org",
                "content": "Successful AI adoption in enterprises requires alignment between technology capabilities and business objectives. Change management and employee training are often underestimated factors in implementation success.",
                "keywords": ["ai", "enterprise", "strategy", "digital transformation", "business"]
            },
            {
                "url": "https://wired.com/future-of-work-ai",
                "title": "How AI is Reshaping the Future of Work",
                "domain": "wired.com",
                "content": "Artificial intelligence is transforming workplaces across industries. Automation of routine tasks is freeing workers for higher-value activities. However, concerns about job displacement remain a topic of debate.",
                "keywords": ["ai", "work", "automation", "future", "jobs"]
            },
            {
                "url": "https://reuters.com/tech-regulation-update",
                "title": "Global Tech Regulation Updates",
                "domain": "reuters.com",
                "content": "Governments worldwide are implementing new regulations for technology companies. Data privacy, content moderation, and AI governance are key focus areas. Companies must adapt to an increasingly complex regulatory landscape.",
                "keywords": ["regulation", "tech", "privacy", "governance", "policy"]
            },
            {
                "url": "https://nature.com/articles/quantum-computing-breakthrough",
                "title": "Quantum Computing Achieves Major Milestone",
                "domain": "nature.com",
                "content": "Researchers have demonstrated quantum advantage in practical computational problems. The breakthrough involves error correction techniques that significantly improve qubit stability. This advancement brings quantum computers closer to real-world applications.",
                "keywords": ["quantum", "computing", "physics", "research", "technology"]
            },
            {
                "url": "https://theverge.com/apple-vision-pro-review",
                "title": "Apple Vision Pro: Complete Review",
                "domain": "theverge.com",
                "content": "Apple's spatial computing headset offers impressive mixed reality experiences. The device features advanced eye tracking and hand gesture controls. While expensive, it represents a significant step forward in consumer AR/VR technology.",
                "keywords": ["apple", "vr", "ar", "hardware", "review"]
            },
            {
                "url": "https://wsj.com/markets/cryptocurrency-regulation",
                "title": "Cryptocurrency Faces New Regulatory Framework",
                "domain": "wsj.com",
                "content": "Financial regulators are establishing comprehensive rules for cryptocurrency markets. The framework addresses consumer protection, stablecoin reserves, and exchange licensing requirements. Industry participants are adapting to increased oversight.",
                "keywords": ["cryptocurrency", "bitcoin", "regulation", "finance", "blockchain"]
            },
            {
                "url": "https://mit.edu/research/neural-interface-advances",
                "title": "Neural Interface Technology Advances",
                "domain": "mit.edu",
                "content": "Brain-computer interface research has achieved new precision in signal interpretation. Non-invasive sensors can now detect complex thought patterns with high accuracy. Applications range from medical rehabilitation to enhanced communication.",
                "keywords": ["neuroscience", "brain", "interface", "research", "medical"]
            },
            {
                "url": "https://forbes.com/billionaires/tech-wealth",
                "title": "Tech Billionaires Lead Global Wealth Rankings",
                "domain": "forbes.com",
                "content": "Technology entrepreneurs dominate the list of world's wealthiest individuals. AI company founders have seen particularly rapid wealth accumulation. The concentration of wealth in tech raises questions about market dynamics.",
                "keywords": ["wealth", "billionaire", "tech", "business", "finance"]
            },
            {
                "url": "https://ycombinator.com/library/startup-metrics",
                "title": "Essential Startup Metrics for Growth",
                "domain": "ycombinator.com",
                "content": "Understanding key performance indicators is critical for startup success. Metrics like customer acquisition cost, lifetime value, and monthly recurring revenue provide insights into business health. Investors scrutinize these numbers during due diligence.",
                "keywords": ["startup", "metrics", "growth", "investment", "saas"]
            },
            {
                "url": "https://sciencedirect.com/climate-ai-modeling",
                "title": "AI Models Improve Climate Predictions",
                "domain": "sciencedirect.com",
                "content": "Machine learning algorithms are enhancing climate modeling accuracy. Neural networks can identify patterns in atmospheric data that traditional models miss. These improvements help scientists better predict extreme weather events.",
                "keywords": ["climate", "ai", "modeling", "science", "weather"]
            },
            {
                "url": "https://arstechnica.com/security-vulnerabilities",
                "title": "Critical Security Vulnerabilities Discovered",
                "domain": "arstechnica.com",
                "content": "Security researchers have identified widespread vulnerabilities in common software libraries. The flaws affect millions of devices and require immediate patching. Organizations are urged to review their dependency chains.",
                "keywords": ["security", "vulnerability", "software", "cybersecurity", "patch"]
            },
            {
                "url": "https://economist.com/ai-labor-market",
                "title": "AI Impact on Global Labor Markets",
                "domain": "economist.com",
                "content": "Economic analysis reveals shifting employment patterns due to AI adoption. While some jobs are automated, new roles are emerging in AI development and oversight. The transition requires significant workforce reskilling initiatives.",
                "keywords": ["ai", "economics", "labor", "employment", "automation"]
            },
            {
                "url": "https://nytimes.com/tech/social-media-algorithms",
                "title": "Social Media Algorithms Under Scrutiny",
                "domain": "nytimes.com",
                "content": "Lawmakers are examining how social media recommendation systems influence public discourse. Concerns focus on content amplification and user engagement optimization. Platforms face pressure to increase algorithm transparency.",
                "keywords": ["social media", "algorithm", "regulation", "technology", "politics"]
            },
            {
                "url": "https://aws.amazon.com/serverless-architecture",
                "title": "Serverless Architecture Best Practices",
                "domain": "aws.amazon.com",
                "content": "Serverless computing enables developers to build applications without managing infrastructure. Functions execute in response to events, scaling automatically with demand. Cost optimization and cold start management are key considerations.",
                "keywords": ["serverless", "cloud", "aws", "architecture", "development"]
            },
            {
                "url": "https://nvidia.com/gpu-ai-training",
                "title": "GPU Technology Powers AI Training",
                "domain": "nvidia.com",
                "content": "Graphics processing units remain essential for training large AI models. New chip architectures deliver significant performance improvements for deep learning workloads. The demand for AI compute continues to drive hardware innovation.",
                "keywords": ["gpu", "nvidia", "ai", "hardware", "training"]
            },
            {
                "url": "https://openai.com/research/gpt-advances",
                "title": "GPT Model Capabilities and Limitations",
                "domain": "openai.com",
                "content": "Large language models demonstrate remarkable abilities in text generation and reasoning. However, challenges remain in factual accuracy and hallucination prevention. Ongoing research focuses on alignment and safety improvements.",
                "keywords": ["gpt", "llm", "ai", "openai", "language model"]
            },
            {
                "url": "https://mozilla.org/privacy-web-standards",
                "title": "Privacy-Focused Web Standards Emerge",
                "domain": "mozilla.org",
                "content": "Browser vendors are implementing new privacy protections for web users. Features like enhanced tracking protection and privacy sandboxes limit data collection. These changes impact advertising and analytics industries.",
                "keywords": ["privacy", "browser", "web", "standards", "security"]
            },
            {
                "url": "https://kubernetes.io/container-orchestration",
                "title": "Container Orchestration with Kubernetes",
                "domain": "kubernetes.io",
                "content": "Kubernetes has become the standard for managing containerized applications at scale. The platform automates deployment, scaling, and operations of application containers. Organizations benefit from improved resource utilization and reliability.",
                "keywords": ["kubernetes", "containers", "devops", "cloud", "infrastructure"]
            }
        ]
    
    def _tokenize(self, text: str) -> List[str]:
        return re.findall(r'\b\w+\b', text.lower())
    
    def _remove_stop_words(self, terms: List[str]) -> List[str]:
        return [term for term in terms if term not in STOP_WORDS]
    
    def _compute_document_frequencies(self) -> Dict[str, int]:
        df: Counter = Counter()
        for doc in self.simulated_index:
            terms: Set[str] = set()
            terms.update(self._tokenize(doc["title"]))
            terms.update(self._tokenize(doc["content"]))
            terms.update(doc["keywords"])
            for term in terms:
                df[term] += 1
        return dict(df)
    
    def _compute_tf(self, term: str, text: str, title_weight: float = 1.0) -> float:
        words = self._tokenize(text)
        if not words:
            return 0.0
        term_lower = term.lower()
        term_count = words.count(term_lower)
        return (term_count * title_weight) / len(words)
    
    def _compute_idf(self, term: str) -> float:
        df = self._document_frequencies.get(term.lower(), 0)
        if df == 0:
            return 0.0
        return math.log((self._total_documents + 1) / (df + 1)) + 1
    
    def _calculate_relevance(self, query: str, document: Dict[str, Any]) -> float:
        query_terms = self._tokenize(query)
        query_terms = self._remove_stop_words(query_terms)
        query_term_set: Set[str] = set(query_terms)
        
        if not query_term_set:
            return 0.0
        
        title_text = document["title"].lower()
        content_text = document["content"].lower()
        keywords: Set[str] = set(document["keywords"])
        
        title_terms = self._tokenize(title_text)
        content_terms = self._tokenize(content_text)
        
        tfidf_score = 0.0
        for term in query_term_set:
            title_tf = self._compute_tf(term, title_text, title_weight=3.0)
            content_tf = self._compute_tf(term, content_text, title_weight=1.0)
            combined_tf = title_tf + content_tf
            idf = self._compute_idf(term)
            tfidf_score += combined_tf * idf
        
        title_boost = 0.0
        matched_title_terms: Set[str] = set()
        for term in query_term_set:
            if term in title_text and term not in matched_title_terms:
                title_boost += 0.15
                matched_title_terms.add(term)
        
        keyword_boost = 0.0
        matched_keyword_terms: Set[str] = set()
        for term in query_term_set:
            if term in keywords and term not in matched_keyword_terms:
                keyword_boost += 0.1
                matched_keyword_terms.add(term)
        
        title_term_set: Set[str] = set(title_terms)
        content_term_set: Set[str] = set(content_terms)
        
        title_coverage = len(query_term_set & title_term_set) / len(query_term_set)
        content_coverage = len(query_term_set & content_term_set) / len(query_term_set)
        
        coverage_score = (title_coverage * 0.3 + content_coverage * 0.2)
        
        final_score = tfidf_score + title_boost + keyword_boost + coverage_score
        
        normalized_score = min(1.0, final_score / 2.0)
        
        return round(normalized_score, 3)
    
    def _apply_source_policy(
        self,
        results: List[Dict[str, Any]],
        source_policy: Optional[SourcePolicy]
    ) -> List[Dict[str, Any]]:
        if source_policy is None:
            return results
        
        filtered = results
        
        if source_policy.include_domains:
            filtered = [
                r for r in filtered
                if r["domain"] in source_policy.include_domains
            ]
        
        if source_policy.exclude_domains:
            filtered = [
                r for r in filtered
                if r["domain"] not in source_policy.exclude_domains
            ]
        
        return filtered
    
    def _split_sentences(self, text: str) -> List[str]:
        abbreviation_pattern = r'\b(' + '|'.join(re.escape(abbr) for abbr in ABBREVIATIONS) + r')\.'
        placeholder = '\x00'
        protected_text = re.sub(abbreviation_pattern, r'\1' + placeholder, text, flags=re.IGNORECASE)
        sentence_pattern = r'(?<=[.!?])\s+'
        raw_sentences = re.split(sentence_pattern, protected_text)
        sentences = [s.replace(placeholder, '.').strip() for s in raw_sentences if s.strip()]
        return sentences
    
    def _truncate_at_word_boundary(self, text: str, max_length: int) -> str:
        if len(text) <= max_length:
            return text
        truncated = text[:max_length]
        last_space = truncated.rfind(' ')
        if last_space > max_length * 0.5:
            truncated = truncated[:last_space]
        return truncated.rstrip()
    
    def _format_for_mode(self, result: Dict[str, Any], mode: str) -> str:
        content = result["content"]
        
        if mode == "agentic":
            sentences = self._split_sentences(content)
            condensed = " ".join(sentences[:2]) if sentences else content
            return self._truncate_at_word_boundary(condensed, 200)
        else:
            return content
    
    def _generate_cache_key(self, request: SearchRequest) -> str:
        key_data: Dict[str, Any] = {
            "query": request.query,
            "mode": request.mode,
            "max_results": request.max_results,
            "include_content": request.include_content,
            "source_policy": None
        }
        if request.source_policy:
            key_data["source_policy"] = {
                "include_domains": sorted(request.source_policy.include_domains or []),
                "exclude_domains": sorted(request.source_policy.exclude_domains or [])
            }
        key_string = json.dumps(key_data, sort_keys=True)
        return f"search:cache:{hashlib.sha256(key_string.encode()).hexdigest()}"
    
    async def _get_cached_response(self, cache_key: str) -> Optional[tuple[SearchResponse, int]]:
        if not self.redis:
            return None
        
        try:
            cache_start = time.time()
            cached_data = await self.redis.get(cache_key)
            cache_read_time = int((time.time() - cache_start) * 1000)
            
            if cached_data is None:
                return None
            
            data = json.loads(cached_data)
            results = [SearchResult(**r) for r in data["results"]]
            metadata = SearchMetadata(**data["metadata"])
            metadata.cached = True
            metadata.processing_time_ms = cache_read_time
            return SearchResponse(results=results, metadata=metadata), cache_read_time
        except (json.JSONDecodeError, KeyError, TypeError) as e:
            logger.warning(f"Failed to parse cached response: {e}", extra={"cache_key": cache_key})
            return None
        except Exception as e:
            logger.error(f"Redis get operation failed: {e}", extra={"cache_key": cache_key})
            return None
    
    async def _set_cached_response(self, cache_key: str, response: SearchResponse) -> None:
        if not self.redis:
            return
        
        try:
            cache_data = {
                "results": [r.model_dump() for r in response.results],
                "metadata": response.metadata.model_dump()
            }
            await self.redis.set(cache_key, json.dumps(cache_data), ex=self.cache_ttl)
        except Exception as e:
            logger.error(f"Redis set operation failed: {e}", extra={"cache_key": cache_key})
    
    def _validate_request(self, request: SearchRequest) -> None:
        if request.max_results <= 0:
            raise ValueError("max_results must be greater than 0")
        if not request.query or not request.query.strip():
            raise ValueError("query cannot be empty")
    
    async def search(self, request: SearchRequest) -> SearchResponse:
        start_time = time.time()
        
        self._validate_request(request)
        
        cache_key = self._generate_cache_key(request)
        cached_result = await self._get_cached_response(cache_key)
        if cached_result:
            cached_response, _ = cached_result
            return cached_response
        
        scored_results: List[Dict[str, Any]] = []
        for doc in self.simulated_index:
            relevance = self._calculate_relevance(request.query, doc)
            if relevance > 0:
                scored_results.append({
                    **doc,
                    "relevance_score": relevance
                })
        
        scored_results.sort(key=lambda x: x["relevance_score"], reverse=True)
        
        if request.source_policy:
            scored_results = self._apply_source_policy(scored_results, request.source_policy)
        
        scored_results = scored_results[:request.max_results]
        
        search_results: List[SearchResult] = []
        for rank, result in enumerate(scored_results, 1):
            snippet = self._format_for_mode(result, request.mode)
            
            search_result = SearchResult(
                rank=rank,
                url=result["url"],
                title=result["title"],
                domain=result["domain"],
                snippet=self._truncate_at_word_boundary(snippet, 300),
                content=result["content"] if request.include_content else None,
                relevance_score=result["relevance_score"]
            )
            search_results.append(search_result)
        
        processing_time = int((time.time() - start_time) * 1000)
        
        metadata = SearchMetadata(
            query=request.query,
            mode=request.mode,
            total_results=len(search_results),
            processing_time_ms=processing_time,
            cached=False
        )
        
        response = SearchResponse(
            results=search_results,
            metadata=metadata
        )
        
        await self._set_cached_response(cache_key, response)
        
        return response
    
    async def search_agentic(self, query: str, max_results: int = 5) -> List[Dict[str, Any]]:
        if max_results <= 0:
            raise ValueError("max_results must be greater than 0")
        if not query or not query.strip():
            raise ValueError("query cannot be empty")
        
        request = SearchRequest(
            query=query,
            mode="agentic",
            max_results=max_results,
            include_content=False
        )
        
        response = await self.search(request)
        
        return [
            {
                "url": r.url,
                "title": r.title,
                "snippet": r.snippet
            }
            for r in response.results
        ]
