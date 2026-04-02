import time
import re
import asyncio
from typing import Optional, List, Dict, Any
from urllib.parse import urljoin, urlparse
from bs4 import BeautifulSoup
import html2text
import httpx

from app.config import settings
from app.schemas.extract import (
    ExtractRequest,
    ExtractResponse,
    ExtractedLink,
    ExtractedImage,
    ExtractMetadata,
)


class ExtractError(Exception):
    def __init__(self, message: str, status_code: Optional[int] = None, retryable: bool = False):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class ExtractService:
    def __init__(self):
        self.html_converter = html2text.HTML2Text()
        self.html_converter.ignore_links = False
        self.html_converter.ignore_images = False
        self.html_converter.body_width = 0
        self.html_converter.unicode_snob = True
        self.timeout = settings.extract_timeout
        self.max_retries = settings.extract_max_retries
        self.base_retry_delay = 1.0
    
    async def fetch_html(self, url: str) -> str:
        last_exception = None
        
        for attempt in range(self.max_retries):
            try:
                async with httpx.AsyncClient(timeout=self.timeout, follow_redirects=True) as client:
                    headers = {
                        "User-Agent": "ParallelWebSystems/1.0 (Compatible; Bot)",
                        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    }
                    response = await client.get(url, headers=headers)
                    
                    if response.status_code >= 500:
                        raise ExtractError(
                            f"Server error: HTTP {response.status_code}",
                            status_code=response.status_code,
                            retryable=True
                        )
                    
                    if response.status_code == 429:
                        raise ExtractError(
                            "Rate limited by server",
                            status_code=429,
                            retryable=True
                        )
                    
                    if response.status_code == 404:
                        raise ExtractError(
                            f"Page not found: {url}",
                            status_code=404,
                            retryable=False
                        )
                    
                    if response.status_code == 403:
                        raise ExtractError(
                            f"Access forbidden: {url}",
                            status_code=403,
                            retryable=False
                        )
                    
                    if response.status_code >= 400:
                        raise ExtractError(
                            f"Client error: HTTP {response.status_code}",
                            status_code=response.status_code,
                            retryable=False
                        )
                    
                    return response.text
                    
            except httpx.TimeoutException as e:
                last_exception = ExtractError(
                    f"Request timed out after {self.timeout} seconds",
                    retryable=True
                )
            except httpx.ConnectError as e:
                last_exception = ExtractError(
                    f"Connection failed: {str(e)}",
                    retryable=True
                )
            except httpx.TooManyRedirects as e:
                raise ExtractError(
                    "Too many redirects",
                    retryable=False
                )
            except ExtractError as e:
                if not e.retryable:
                    raise
                last_exception = e
            except httpx.RequestError as e:
                last_exception = ExtractError(
                    f"Request failed: {str(e)}",
                    retryable=True
                )
            
            if attempt < self.max_retries - 1:
                delay = self.base_retry_delay * (2 ** attempt)
                await asyncio.sleep(delay)
        
        if last_exception:
            raise last_exception
        raise ExtractError("Failed to fetch URL after retries", retryable=False)
    
    def _extract_metadata(self, soup: BeautifulSoup, html: str) -> Dict[str, Any]:
        title = None
        title_tag = soup.find("title")
        if title_tag:
            title = title_tag.get_text(strip=True)
        
        og_title = soup.find("meta", property="og:title")
        if og_title and og_title.get("content"):
            title = og_title["content"]
        
        description = None
        meta_desc = soup.find("meta", attrs={"name": "description"})
        if meta_desc and meta_desc.get("content"):
            description = meta_desc["content"]
        
        og_desc = soup.find("meta", property="og:description")
        if og_desc and og_desc.get("content"):
            description = og_desc["content"]
        
        canonical = None
        canonical_tag = soup.find("link", rel="canonical")
        if canonical_tag and canonical_tag.get("href"):
            canonical = canonical_tag["href"]
        
        language = None
        html_tag = soup.find("html")
        if html_tag and html_tag.get("lang"):
            language = html_tag["lang"]
        
        text_content = soup.get_text(separator=" ", strip=True)
        word_count = len(text_content.split())
        
        return {
            "title": title,
            "description": description,
            "canonical_url": canonical,
            "language": language,
            "word_count": word_count
        }
    
    def _extract_links(self, soup: BeautifulSoup, base_url: Optional[str] = None) -> List[ExtractedLink]:
        links = []
        seen_urls = set()
        
        for a_tag in soup.find_all("a", href=True):
            href = a_tag["href"]
            text = a_tag.get_text(strip=True)
            
            if not text:
                continue
            
            if base_url:
                href = urljoin(base_url, href)
            
            if href in seen_urls:
                continue
            seen_urls.add(href)
            
            if href.startswith(("http://", "https://")):
                links.append(ExtractedLink(text=text[:200], url=href))
        
        return links[:100]
    
    def _extract_images(self, soup: BeautifulSoup, base_url: Optional[str] = None) -> List[ExtractedImage]:
        images = []
        seen_srcs = set()
        
        for img_tag in soup.find_all("img", src=True):
            src = img_tag["src"]
            alt = img_tag.get("alt", "")
            
            if base_url:
                src = urljoin(base_url, src)
            
            if src in seen_srcs:
                continue
            seen_srcs.add(src)
            
            if src.startswith(("http://", "https://", "data:")):
                images.append(ExtractedImage(alt=alt[:200], src=src))
        
        return images[:50]
    
    def _clean_html(self, soup: BeautifulSoup) -> BeautifulSoup:
        for element in soup.find_all(["script", "style", "nav", "header", "footer", "aside", "iframe", "noscript"]):
            element.decompose()
        
        unwanted_classes = ["ad", "advertisement", "banner", "popup", "modal", "cookie", "newsletter"]
        escaped_pattern = "|".join(re.escape(cls) for cls in unwanted_classes)
        pattern = re.compile(f"({escaped_pattern})", re.I)
        
        for element in soup.find_all(class_=pattern):
            element.decompose()
        
        return soup
    
    def _convert_to_markdown(self, html: str) -> str:
        markdown = self.html_converter.handle(html)
        
        markdown = re.sub(r'\n{3,}', '\n\n', markdown)
        markdown = re.sub(r'^[ \t]+', '', markdown, flags=re.MULTILINE)
        
        return markdown.strip()
    
    def _guided_extraction(self, soup: BeautifulSoup, objective: str) -> Dict[str, Any]:
        objective_lower = objective.lower()
        
        result = {
            "relevant_sections": [],
            "extracted_data": {}
        }
        
        contact_keywords = ["contact", "email", "phone", "address"]
        if any(word in objective_lower for word in contact_keywords):
            text = soup.get_text()
            email_pattern = r'[\w.+-]+@[\w-]+\.[\w.-]+'
            emails = re.findall(email_pattern, text)
            phone_pattern = r'[\+]?[(]?[0-9]{1,3}[)]?[-\s\.]?[0-9]{1,4}[-\s\.]?[0-9]{1,4}[-\s\.]?[0-9]{1,9}'
            phones = re.findall(phone_pattern, text)
            result["extracted_data"]["emails"] = list(set(emails))[:10]
            result["extracted_data"]["phones"] = list(set(phones))[:10]
        
        price_keywords = ["price", "cost", "pricing"]
        dollar_in_objective = "$" in objective
        if any(word in objective_lower for word in price_keywords) or dollar_in_objective:
            text = soup.get_text()
            price_pattern = r'\$[\d,]+(?:\.\d{2})?'
            price_patterns = re.findall(price_pattern, text)
            result["extracted_data"]["prices"] = list(set(price_patterns))[:20]
        
        date_keywords = ["date", "time", "when", "schedule"]
        if any(word in objective_lower for word in date_keywords):
            text = soup.get_text()
            date_pattern = r'\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2},?\s+\d{4}\b'
            date_patterns = re.findall(date_pattern, text, re.I)
            result["extracted_data"]["dates"] = list(set(date_patterns))[:20]
        
        keywords = [w for w in objective_lower.split() if len(w) > 3]
        
        for tag in soup.find_all(["p", "div", "section", "article"]):
            text = tag.get_text(strip=True)
            if len(text) > 50 and any(kw in text.lower() for kw in keywords):
                result["relevant_sections"].append(text[:500])
                if len(result["relevant_sections"]) >= 10:
                    break
        
        return result
    
    async def extract(self, request: ExtractRequest) -> ExtractResponse:
        start_time = time.time()
        
        html = request.html
        base_url = request.url
        
        if not html and request.url:
            html = await self.fetch_html(request.url)
        
        if not html:
            raise ValueError("Either 'url' or 'html' must be provided")
        
        soup = BeautifulSoup(html, "html.parser")
        
        raw_metadata = self._extract_metadata(soup, html)
        
        links = []
        if request.include_links:
            links = self._extract_links(soup, base_url)
        
        images = []
        if request.include_images:
            images = self._extract_images(soup, base_url)
        
        cleaned_soup = self._clean_html(soup)
        
        main_content = cleaned_soup.find("main") or cleaned_soup.find("article") or cleaned_soup.find("body") or cleaned_soup
        
        content_text = main_content.get_text(separator="\n", strip=True)
        
        markdown = self._convert_to_markdown(str(main_content))
        
        guided_result = None
        if request.objective:
            guided_result = self._guided_extraction(soup, request.objective)
        
        processing_time = int((time.time() - start_time) * 1000)
        
        metadata = ExtractMetadata(
            title=raw_metadata["title"],
            description=raw_metadata["description"],
            canonical_url=raw_metadata["canonical_url"],
            language=raw_metadata["language"],
            word_count=raw_metadata["word_count"],
            extraction_time_ms=processing_time
        )
        
        return ExtractResponse(
            content=content_text,
            markdown=markdown,
            links=links,
            images=images,
            metadata=metadata,
            guided_extraction=guided_result
        )
