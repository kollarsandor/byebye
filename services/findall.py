import asyncio
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models.findall import Candidate, FindAllRun
from app.schemas.findall import (
    CandidateResponse,
    EnrichmentField,
    FindAllExtendRequest,
    FindAllIngestRequest,
    FindAllIngestResponse,
    FindAllMetrics,
    FindAllRunCreate,
    FindAllRunResponse,
    MatchCondition,
)

__all__ = [
    "EnrichmentFramework",
    "FindAllService",
]

logger = logging.getLogger(__name__)

LOW_MATCH_RATE_THRESHOLD = 0.05
MAX_CONCURRENT_ENRICHMENTS = 10

CITY_TO_TIMEZONE: Dict[str, str] = {
    "San Francisco": "America/Los_Angeles",
    "New York": "America/New_York",
    "Austin": "America/Chicago",
    "Boston": "America/New_York",
    "Seattle": "America/Los_Angeles",
    "Chicago": "America/Chicago",
    "Los Angeles": "America/Los_Angeles",
    "Denver": "America/Denver",
}


class EnrichmentFramework:
    def __init__(self) -> None:
        self.enrichment_sources: Dict[str, Callable[[Dict[str, Any], List[str]], Any]] = {
            "company_registry": self._enrich_from_company_registry,
            "social_profiles": self._enrich_from_social_profiles,
            "financial_data": self._enrich_from_financial_data,
            "news_mentions": self._enrich_from_news_mentions,
            "technology_stack": self._enrich_from_technology_stack,
            "location_data": self._enrich_from_location_data,
            "patent_database": self._enrich_from_patent_database,
            "funding_data": self._enrich_from_funding_data,
        }
        self._semaphore = asyncio.Semaphore(MAX_CONCURRENT_ENRICHMENTS)

    async def _enrich_from_company_registry(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_name = entity.get("name", "")
        entity_hash = abs(hash(entity_name)) % 10000

        field_mappings: Dict[str, Any] = {
            "legal_name": f"{entity_name} Inc." if entity_hash % 2 == 0 else f"{entity_name} LLC",
            "registration_number": f"REG-{entity_hash:08d}",
            "incorporation_date": f"{2005 + (entity_hash % 20)}-{1 + (entity_hash % 12):02d}-{1 + (entity_hash % 28):02d}",
            "status": "active" if entity_hash % 5 != 0 else "inactive",
            "jurisdiction": ["Delaware", "California", "New York", "Texas", "Nevada"][entity_hash % 5],
            "description": f"A leading company in {entity.get('industry', 'technology')} delivering innovative solutions to enterprises worldwide.",
            "founded_year": 2005 + (entity_hash % 20),
            "employee_count": [50, 150, 500, 1500, 5000][entity_hash % 5],
            "ceo": ["John Smith", "Sarah Johnson", "Michael Chen", "Emily Davis", "Robert Wilson"][entity_hash % 5],
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_social_profiles(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_name = entity.get("name", "").lower().replace(" ", "")
        entity_hash = abs(hash(entity_name)) % 10000

        field_mappings: Dict[str, Any] = {
            "linkedin_url": f"https://linkedin.com/company/{entity_name}",
            "twitter_handle": f"@{entity_name}",
            "facebook_page": f"https://facebook.com/{entity_name}",
            "instagram_handle": f"@{entity_name}",
            "youtube_channel": f"https://youtube.com/@{entity_name}",
            "follower_count": (entity_hash * 137) % 1000000,
            "website": entity.get("url", f"https://{entity_name}.com"),
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_financial_data(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        revenue = entity.get("revenue")
        if revenue is None or revenue == 0:
            revenue = 1000000
        entity_hash = abs(hash(entity.get("name", ""))) % 10000

        field_mappings: Dict[str, Any] = {
            "annual_revenue": revenue,
            "revenue_growth": round(5 + (entity_hash % 40), 2),
            "profit_margin": round(10 + (entity_hash % 25), 2),
            "market_cap": int(revenue * (2 + (entity_hash % 10))),
            "funding_total": int(revenue * 0.3),
            "valuation": int(revenue * (5 + (entity_hash % 15))),
            "fiscal_year_end": ["December", "March", "June", "September"][entity_hash % 4],
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_news_mentions(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_name = entity.get("name", "")
        entity_hash = abs(hash(entity_name)) % 10000

        topics = ["expansion", "partnership", "product launch", "acquisition", "funding", "leadership change"]
        sentiments = ["positive", "neutral", "negative"]

        field_mappings: Dict[str, Any] = {
            "recent_news_count": 10 + (entity_hash % 90),
            "news_sentiment": sentiments[entity_hash % 3],
            "trending_topics": [topics[i] for i in range((entity_hash % 3) + 1)],
            "media_mentions": 50 + (entity_hash % 450),
            "press_release_count": 5 + (entity_hash % 20),
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_technology_stack(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_hash = abs(hash(entity.get("name", ""))) % 10000

        all_technologies = [
            "Python", "JavaScript", "React", "Node.js", "PostgreSQL", "Redis",
            "AWS", "GCP", "Azure", "Docker", "Kubernetes", "GraphQL",
            "MongoDB", "Elasticsearch", "Kafka", "TensorFlow", "PyTorch"
        ]

        num_techs = 3 + (entity_hash % 8)
        selected_techs = [all_technologies[(entity_hash + i) % len(all_technologies)] for i in range(num_techs)]

        field_mappings: Dict[str, Any] = {
            "technologies": selected_techs,
            "tech_stack_size": len(selected_techs),
            "cloud_provider": ["AWS", "GCP", "Azure", "Multi-cloud"][entity_hash % 4],
            "primary_language": all_technologies[entity_hash % 3],
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_location_data(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_hash = abs(hash(entity.get("name", ""))) % 10000

        cities = [
            ("San Francisco", "CA", "USA", 37.7749, -122.4194),
            ("New York", "NY", "USA", 40.7128, -74.0060),
            ("Austin", "TX", "USA", 30.2672, -97.7431),
            ("Boston", "MA", "USA", 42.3601, -71.0589),
            ("Seattle", "WA", "USA", 47.6062, -122.3321),
            ("Chicago", "IL", "USA", 41.8781, -87.6298),
            ("Los Angeles", "CA", "USA", 34.0522, -118.2437),
            ("Denver", "CO", "USA", 39.7392, -104.9903),
        ]

        city_data = cities[entity_hash % len(cities)]
        city_name = city_data[0]
        tz = CITY_TO_TIMEZONE.get(city_name, "America/New_York")

        field_mappings: Dict[str, Any] = {
            "city": city_name,
            "state": city_data[1],
            "country": city_data[2],
            "latitude": city_data[3],
            "longitude": city_data[4],
            "headquarters": f"{city_name}, {city_data[1]}",
            "timezone": tz,
            "office_count": 1 + (entity_hash % 10),
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_patent_database(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_hash = abs(hash(entity.get("name", ""))) % 10000

        categories = ["Software", "Hardware", "AI/ML", "Networking", "Security", "Data Processing"]

        field_mappings: Dict[str, Any] = {
            "patent_count": entity_hash % 100,
            "pending_patents": entity_hash % 20,
            "patent_categories": [categories[i] for i in range((entity_hash % 3) + 1)],
            "first_patent_year": 2010 + (entity_hash % 10),
            "innovation_score": round(50 + (entity_hash % 50), 1),
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    async def _enrich_from_funding_data(
        self, entity: Dict[str, Any], fields: List[str]
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        entity_hash = abs(hash(entity.get("name", ""))) % 10000
        revenue = entity.get("revenue")
        if revenue is None or revenue == 0:
            revenue = 1000000

        stages = ["Seed", "Series A", "Series B", "Series C", "Series D+", "Public"]
        investors = ["Sequoia", "Andreessen Horowitz", "Benchmark", "Accel", "Greylock", "Index Ventures"]

        field_mappings: Dict[str, Any] = {
            "total_funding": int(revenue * 0.4),
            "last_round_amount": int(revenue * 0.15),
            "funding_stage": stages[min(entity_hash % 6, len(stages) - 1)],
            "lead_investors": [investors[(entity_hash + i) % len(investors)] for i in range(2)],
            "last_funding_date": f"202{3 + (entity_hash % 2)}-{1 + (entity_hash % 12):02d}",
            "investor_count": 2 + (entity_hash % 8),
        }

        for field in fields:
            if field in field_mappings:
                result[field] = field_mappings[field]

        return result

    def _determine_sources_for_field(self, field_name: str) -> List[str]:
        field_to_sources: Dict[str, List[str]] = {
            "description": ["company_registry"],
            "founded": ["company_registry"],
            "founded_year": ["company_registry"],
            "employee": ["company_registry"],
            "employee_count": ["company_registry"],
            "legal_name": ["company_registry"],
            "registration": ["company_registry"],
            "incorporation": ["company_registry"],
            "status": ["company_registry"],
            "jurisdiction": ["company_registry"],
            "ceo": ["company_registry"],
            "headquarters": ["location_data"],
            "website": ["social_profiles"],
            "revenue": ["financial_data"],
            "annual_revenue": ["financial_data"],
            "revenue_growth": ["financial_data"],
            "profit": ["financial_data"],
            "profit_margin": ["financial_data"],
            "market_cap": ["financial_data"],
            "valuation": ["financial_data"],
            "fiscal": ["financial_data"],
            "funding": ["funding_data"],
            "total_funding": ["funding_data"],
            "funding_stage": ["funding_data"],
            "last_round": ["funding_data"],
            "investor": ["funding_data"],
            "lead_investors": ["funding_data"],
            "technologies": ["technology_stack"],
            "tech": ["technology_stack"],
            "tech_stack": ["technology_stack"],
            "cloud_provider": ["technology_stack"],
            "primary_language": ["technology_stack"],
            "patents": ["patent_database"],
            "patent": ["patent_database"],
            "patent_count": ["patent_database"],
            "pending_patents": ["patent_database"],
            "innovation": ["patent_database"],
            "news": ["news_mentions"],
            "recent_news": ["news_mentions"],
            "news_sentiment": ["news_mentions"],
            "trending": ["news_mentions"],
            "media": ["news_mentions"],
            "press": ["news_mentions"],
            "social": ["social_profiles"],
            "linkedin": ["social_profiles"],
            "twitter": ["social_profiles"],
            "facebook": ["social_profiles"],
            "instagram": ["social_profiles"],
            "youtube": ["social_profiles"],
            "follower": ["social_profiles"],
            "location": ["location_data"],
            "city": ["location_data"],
            "state": ["location_data"],
            "country": ["location_data"],
            "latitude": ["location_data"],
            "longitude": ["location_data"],
            "timezone": ["location_data"],
            "office": ["location_data"],
        }

        field_lower = field_name.lower()
        matched_sources: List[str] = []

        for key, sources in field_to_sources.items():
            if key in field_lower or field_lower in key:
                for source in sources:
                    if source not in matched_sources:
                        matched_sources.append(source)

        if not matched_sources:
            return ["company_registry"]

        return matched_sources

    async def enrich_entity(
        self, entity: Dict[str, Any], enrichment_schema: Dict[str, Any]
    ) -> Dict[str, Any]:
        enrichment: Dict[str, Any] = {}
        field_groups: Dict[str, List[str]] = {}
        seen_fields: set[str] = set()

        for field_name in enrichment_schema.keys():
            if field_name in seen_fields:
                continue
            seen_fields.add(field_name)

            sources = self._determine_sources_for_field(field_name)
            for source in sources:
                if source not in field_groups:
                    field_groups[source] = []
                if field_name not in field_groups[source]:
                    field_groups[source].append(field_name)

        async def run_with_semaphore(
            source_name: str, source_func: Callable, fields: List[str]
        ) -> Tuple[str, Dict[str, Any]]:
            async with self._semaphore:
                result = await source_func(entity, fields)
                return source_name, result

        enrichment_tasks = []

        for source_name, fields in field_groups.items():
            if source_name in self.enrichment_sources:
                enrichment_tasks.append(
                    run_with_semaphore(
                        source_name, self.enrichment_sources[source_name], fields
                    )
                )

        if enrichment_tasks:
            results = await asyncio.gather(*enrichment_tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, BaseException):
                    logger.error(
                        "Enrichment source failed with exception: %s",
                        str(result),
                        exc_info=result,
                    )
                    continue
                source_name, source_result = result  # type: ignore[misc]
                for key, value in source_result.items():
                    if key not in enrichment:
                        enrichment[key] = value

        for field_name, field_spec in enrichment_schema.items():
            if field_name not in enrichment:
                field_type = field_spec.get("type", "string") if isinstance(field_spec, dict) else "string"
                if field_type == "number":
                    enrichment[field_name] = 0
                elif field_type == "boolean":
                    enrichment[field_name] = False
                elif field_type == "array":
                    enrichment[field_name] = []
                elif field_type == "object":
                    enrichment[field_name] = {}
                else:
                    enrichment[field_name] = ""

        return enrichment


class FindAllService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.enrichment_framework = EnrichmentFramework()
        self.processor_depths: Dict[str, int] = {
            "preview": 10,
            "lite": 25,
            "base": 50,
            "core": 100,
            "pro": 500,
            "ultra": 1000
        }
        self.batch_size = 100
        self._run_semaphore = asyncio.Semaphore(5)

    def _generate_findall_id(self) -> str:
        return f"fa_{uuid.uuid4().hex[:16]}"

    def _generate_candidate_id(self) -> str:
        return f"cand_{uuid.uuid4().hex[:12]}"

    async def create_run(
        self, user_id: int, request: FindAllRunCreate
    ) -> FindAllRun:
        findall_id = self._generate_findall_id()

        run = FindAllRun(
            findall_id=findall_id,
            user_id=user_id,
            status="queued",
            objective=request.objective,
            entity_type=request.entity_type,
            match_conditions=[c.model_dump() for c in request.match_conditions],
            enrichment_schema={k: v.model_dump() for k, v in request.enrichment_schema.items()},
            exclude_list=request.exclude_list,
            match_limit=request.match_limit,
            processor=request.processor
        )

        self.db.add(run)
        await self.db.commit()
        await self.db.refresh(run)

        return run

    async def get_run(
        self, findall_id: str, user_id: Optional[int] = None
    ) -> Optional[FindAllRun]:
        query = select(FindAllRun).where(FindAllRun.findall_id == findall_id)
        if user_id is not None:
            query = query.where(FindAllRun.user_id == user_id)

        result = await self.db.execute(query)
        return result.scalar_one_or_none()

    async def get_run_with_candidates(
        self,
        findall_id: str,
        user_id: Optional[int] = None,
        offset: int = 0,
        limit: int = 100,
    ) -> Optional[FindAllRun]:
        run = await self.get_run(findall_id, user_id)
        if run:
            candidates_result = await self.db.execute(
                select(Candidate)
                .where(Candidate.findall_run_id == run.id)
                .order_by(Candidate.id)
                .offset(offset)
                .limit(limit)
            )
            run.candidates = list(candidates_result.scalars().all())
        return run

    async def cancel_run(
        self, findall_id: str, user_id: int
    ) -> Optional[FindAllRun]:
        run = await self.get_run(findall_id)
        if run is None:
            return None

        if run.user_id != user_id:  # type: ignore[comparison-overlap]
            raise PermissionError("User does not own this run")

        if str(run.status) in ["queued", "running"]:
            run.status = "cancelled"  # type: ignore[assignment]
            run.termination_reason = "user_cancelled"  # type: ignore[assignment]
            run.completed_at = datetime.now(timezone.utc)  # type: ignore[assignment]
            await self.db.commit()
        return run

    async def _check_cancellation(self, run: FindAllRun) -> bool:
        await self.db.refresh(run)
        return str(run.status) == "cancelled"

    def _build_entity_index(
        self, entity_type: str, depth: int
    ) -> List[Dict[str, Any]]:
        max_depth = max(self.processor_depths.values()) if self.processor_depths else 1000
        depth = max(1, min(depth, max_depth))

        entities_by_type: Dict[str, List[Dict[str, Any]]] = {
            "company": [
                {"name": "TechCorp Solutions", "url": "https://techcorp.com", "industry": "Technology", "size": "Enterprise", "revenue": 500000000, "founded_year": 2005, "employee_count": 5000},
                {"name": "DataFlow Analytics", "url": "https://dataflow.io", "industry": "Analytics", "size": "Mid-Market", "revenue": 50000000, "founded_year": 2015, "employee_count": 250},
                {"name": "CloudNine Infrastructure", "url": "https://cloudnine.net", "industry": "Cloud Computing", "size": "Enterprise", "revenue": 200000000, "founded_year": 2010, "employee_count": 1500},
                {"name": "AI Pioneers Inc", "url": "https://aipioneers.com", "industry": "Artificial Intelligence", "size": "Startup", "revenue": 5000000, "founded_year": 2020, "employee_count": 50},
                {"name": "SecureNet Systems", "url": "https://securenet.io", "industry": "Cybersecurity", "size": "Mid-Market", "revenue": 75000000, "founded_year": 2012, "employee_count": 400},
                {"name": "GreenTech Innovations", "url": "https://greentech.co", "industry": "CleanTech", "size": "Startup", "revenue": 10000000, "founded_year": 2019, "employee_count": 80},
                {"name": "FinanceFlow Corp", "url": "https://financeflow.com", "industry": "FinTech", "size": "Enterprise", "revenue": 300000000, "founded_year": 2008, "employee_count": 2000},
                {"name": "HealthData Systems", "url": "https://healthdata.io", "industry": "HealthTech", "size": "Mid-Market", "revenue": 80000000, "founded_year": 2014, "employee_count": 350},
                {"name": "EduLearn Platform", "url": "https://edulearn.com", "industry": "EdTech", "size": "Mid-Market", "revenue": 40000000, "founded_year": 2016, "employee_count": 200},
                {"name": "LogiChain Solutions", "url": "https://logichain.net", "industry": "Supply Chain", "size": "Enterprise", "revenue": 150000000, "founded_year": 2011, "employee_count": 800},
                {"name": "MediaStream Inc", "url": "https://mediastream.tv", "industry": "Media", "size": "Mid-Market", "revenue": 60000000, "founded_year": 2013, "employee_count": 300},
                {"name": "RoboTech Industries", "url": "https://robotech.io", "industry": "Robotics", "size": "Startup", "revenue": 15000000, "founded_year": 2018, "employee_count": 100},
                {"name": "SpaceVentures Corp", "url": "https://spaceventures.com", "industry": "Aerospace", "size": "Enterprise", "revenue": 1000000000, "founded_year": 2002, "employee_count": 8000},
                {"name": "BioGen Research", "url": "https://biogen-research.com", "industry": "Biotech", "size": "Mid-Market", "revenue": 90000000, "founded_year": 2009, "employee_count": 450},
                {"name": "QuantumLeap Computing", "url": "https://quantumleap.io", "industry": "Quantum Computing", "size": "Startup", "revenue": 8000000, "founded_year": 2021, "employee_count": 60},
                {"name": "RetailMax Global", "url": "https://retailmax.com", "industry": "Retail Technology", "size": "Enterprise", "revenue": 400000000, "founded_year": 2006, "employee_count": 3500},
                {"name": "PropTech Ventures", "url": "https://proptech.io", "industry": "Real Estate Tech", "size": "Mid-Market", "revenue": 55000000, "founded_year": 2017, "employee_count": 220},
                {"name": "AgriTech Solutions", "url": "https://agritech.co", "industry": "AgTech", "size": "Startup", "revenue": 12000000, "founded_year": 2019, "employee_count": 90},
                {"name": "InsureTech Pro", "url": "https://insuretech.com", "industry": "InsurTech", "size": "Mid-Market", "revenue": 70000000, "founded_year": 2015, "employee_count": 320},
                {"name": "LegalEase Software", "url": "https://legalease.io", "industry": "LegalTech", "size": "Startup", "revenue": 18000000, "founded_year": 2018, "employee_count": 110},
            ],
            "person": [
                {"name": "John Smith", "url": "https://linkedin.com/in/johnsmith", "title": "CEO", "company": "TechCorp Solutions", "industry": "Technology", "experience_years": 20},
                {"name": "Sarah Johnson", "url": "https://linkedin.com/in/sarahjohnson", "title": "CTO", "company": "DataFlow Analytics", "industry": "Analytics", "experience_years": 15},
                {"name": "Michael Chen", "url": "https://linkedin.com/in/michaelchen", "title": "VP Engineering", "company": "CloudNine Infrastructure", "industry": "Cloud Computing", "experience_years": 12},
                {"name": "Emily Davis", "url": "https://linkedin.com/in/emilydavis", "title": "Founder", "company": "AI Pioneers Inc", "industry": "Artificial Intelligence", "experience_years": 10},
                {"name": "Robert Wilson", "url": "https://linkedin.com/in/robertwilson", "title": "CFO", "company": "FinanceFlow Corp", "industry": "FinTech", "experience_years": 18},
                {"name": "Jennifer Lee", "url": "https://linkedin.com/in/jenniferlee", "title": "COO", "company": "SecureNet Systems", "industry": "Cybersecurity", "experience_years": 14},
                {"name": "David Martinez", "url": "https://linkedin.com/in/davidmartinez", "title": "Head of Product", "company": "HealthData Systems", "industry": "HealthTech", "experience_years": 11},
                {"name": "Amanda Brown", "url": "https://linkedin.com/in/amandabrown", "title": "VP Sales", "company": "EduLearn Platform", "industry": "EdTech", "experience_years": 13},
                {"name": "Christopher Taylor", "url": "https://linkedin.com/in/christophertaylor", "title": "Chief Scientist", "company": "QuantumLeap Computing", "industry": "Quantum Computing", "experience_years": 16},
                {"name": "Jessica Anderson", "url": "https://linkedin.com/in/jessicaanderson", "title": "Managing Director", "company": "SpaceVentures Corp", "industry": "Aerospace", "experience_years": 22},
            ],
            "product": [
                {"name": "CloudManager Pro", "url": "https://cloudnine.net/products/cloudmanager", "category": "Cloud Infrastructure", "pricing": "Enterprise", "rating": 4.8},
                {"name": "DataStream Analytics Suite", "url": "https://dataflow.io/products/datastream", "category": "Business Intelligence", "pricing": "Subscription", "rating": 4.6},
                {"name": "SecureVault Enterprise", "url": "https://securenet.io/products/securevault", "category": "Security", "pricing": "Enterprise", "rating": 4.9},
                {"name": "AI Assistant Platform", "url": "https://aipioneers.com/products/assistant", "category": "AI/ML", "pricing": "Usage-based", "rating": 4.5},
                {"name": "FinanceHub", "url": "https://financeflow.com/products/financehub", "category": "Financial Software", "pricing": "Enterprise", "rating": 4.7},
                {"name": "HealthTracker Pro", "url": "https://healthdata.io/products/healthtracker", "category": "Healthcare", "pricing": "Subscription", "rating": 4.4},
                {"name": "EduLearn LMS", "url": "https://edulearn.com/products/lms", "category": "Education", "pricing": "Per-seat", "rating": 4.6},
                {"name": "LogiChain Suite", "url": "https://logichain.net/products/suite", "category": "Supply Chain", "pricing": "Enterprise", "rating": 4.5},
                {"name": "MediaStream Platform", "url": "https://mediastream.tv/products/platform", "category": "Media", "pricing": "Usage-based", "rating": 4.3},
                {"name": "RoboControl System", "url": "https://robotech.io/products/robocontrol", "category": "Robotics", "pricing": "Custom", "rating": 4.8},
            ],
            "service": [
                {"name": "Cloud Migration Services", "url": "https://cloudnine.net/services/migration", "category": "Professional Services", "delivery": "Project-based", "avg_engagement": 6},
                {"name": "Data Analytics Consulting", "url": "https://dataflow.io/services/consulting", "category": "Consulting", "delivery": "Retainer", "avg_engagement": 12},
                {"name": "Security Assessment", "url": "https://securenet.io/services/assessment", "category": "Security Services", "delivery": "Project-based", "avg_engagement": 2},
                {"name": "AI Implementation", "url": "https://aipioneers.com/services/implementation", "category": "Technical Services", "delivery": "Project-based", "avg_engagement": 8},
                {"name": "Financial Integration", "url": "https://financeflow.com/services/integration", "category": "Integration Services", "delivery": "Project-based", "avg_engagement": 4},
                {"name": "Healthcare IT Consulting", "url": "https://healthdata.io/services/consulting", "category": "Healthcare IT", "delivery": "Retainer", "avg_engagement": 18},
                {"name": "EdTech Implementation", "url": "https://edulearn.com/services/implementation", "category": "Education Services", "delivery": "Project-based", "avg_engagement": 3},
                {"name": "Supply Chain Optimization", "url": "https://logichain.net/services/optimization", "category": "Consulting", "delivery": "Retainer", "avg_engagement": 12},
            ],
            "technology": [
                {"name": "Kubernetes", "url": "https://kubernetes.io", "category": "Container Orchestration", "type": "Open Source", "adoption": "High"},
                {"name": "TensorFlow", "url": "https://tensorflow.org", "category": "Machine Learning", "type": "Open Source", "adoption": "High"},
                {"name": "React", "url": "https://reactjs.org", "category": "Frontend Framework", "type": "Open Source", "adoption": "Very High"},
                {"name": "PostgreSQL", "url": "https://postgresql.org", "category": "Database", "type": "Open Source", "adoption": "High"},
                {"name": "Apache Kafka", "url": "https://kafka.apache.org", "category": "Message Queue", "type": "Open Source", "adoption": "High"},
                {"name": "Elasticsearch", "url": "https://elastic.co", "category": "Search Engine", "type": "Open Source", "adoption": "High"},
                {"name": "Redis", "url": "https://redis.io", "category": "Cache/Database", "type": "Open Source", "adoption": "Very High"},
                {"name": "GraphQL", "url": "https://graphql.org", "category": "API", "type": "Open Source", "adoption": "Growing"},
            ],
            "patent": [
                {"name": "US10123456 - Machine Learning Optimization", "url": "https://patents.google.com/US10123456", "assignee": "TechCorp Solutions", "filing_date": "2020-01-15", "status": "Granted"},
                {"name": "US10234567 - Cloud Resource Allocation", "url": "https://patents.google.com/US10234567", "assignee": "CloudNine Infrastructure", "filing_date": "2019-06-20", "status": "Granted"},
                {"name": "US10345678 - Data Encryption Method", "url": "https://patents.google.com/US10345678", "assignee": "SecureNet Systems", "filing_date": "2021-03-10", "status": "Pending"},
                {"name": "US10456789 - Neural Network Architecture", "url": "https://patents.google.com/US10456789", "assignee": "AI Pioneers Inc", "filing_date": "2022-02-28", "status": "Granted"},
                {"name": "US10567890 - Quantum Error Correction", "url": "https://patents.google.com/US10567890", "assignee": "QuantumLeap Computing", "filing_date": "2023-01-05", "status": "Pending"},
            ],
            "funding_round": [
                {"name": "TechCorp Series D", "url": "https://crunchbase.com/funding/techcorp-d", "company": "TechCorp Solutions", "amount": 150000000, "round_type": "Series D", "date": "2023-06-15"},
                {"name": "AI Pioneers Seed", "url": "https://crunchbase.com/funding/aipioneers-seed", "company": "AI Pioneers Inc", "amount": 5000000, "round_type": "Seed", "date": "2021-01-20"},
                {"name": "CloudNine Series C", "url": "https://crunchbase.com/funding/cloudnine-c", "company": "CloudNine Infrastructure", "amount": 80000000, "round_type": "Series C", "date": "2022-09-10"},
                {"name": "DataFlow Series B", "url": "https://crunchbase.com/funding/dataflow-b", "company": "DataFlow Analytics", "amount": 35000000, "round_type": "Series B", "date": "2023-03-25"},
                {"name": "QuantumLeap Series A", "url": "https://crunchbase.com/funding/quantumleap-a", "company": "QuantumLeap Computing", "amount": 20000000, "round_type": "Series A", "date": "2023-11-01"},
            ],
            "acquisition": [
                {"name": "TechCorp acquires DataInsights", "url": "https://techcrunch.com/acquisition/techcorp-datainsights", "acquirer": "TechCorp Solutions", "target": "DataInsights Inc", "amount": 500000000, "date": "2023-04-20"},
                {"name": "FinanceFlow acquires PaymentPro", "url": "https://techcrunch.com/acquisition/financeflow-paymentpro", "acquirer": "FinanceFlow Corp", "target": "PaymentPro Ltd", "amount": 200000000, "date": "2022-11-15"},
                {"name": "SecureNet acquires CyberShield", "url": "https://techcrunch.com/acquisition/securenet-cybershield", "acquirer": "SecureNet Systems", "target": "CyberShield Inc", "amount": 75000000, "date": "2023-07-01"},
                {"name": "CloudNine acquires ServerStack", "url": "https://techcrunch.com/acquisition/cloudnine-serverstack", "acquirer": "CloudNine Infrastructure", "target": "ServerStack Corp", "amount": 120000000, "date": "2023-02-28"},
            ],
            "partnership": [
                {"name": "TechCorp-Microsoft Alliance", "url": "https://techcorp.com/partnerships/microsoft", "partner1": "TechCorp Solutions", "partner2": "Microsoft", "type": "Strategic", "announced": "2023-05-10"},
                {"name": "CloudNine-AWS Partnership", "url": "https://cloudnine.net/partnerships/aws", "partner1": "CloudNine Infrastructure", "partner2": "AWS", "type": "Technology", "announced": "2022-08-20"},
                {"name": "AI Pioneers-Stanford Research", "url": "https://aipioneers.com/partnerships/stanford", "partner1": "AI Pioneers Inc", "partner2": "Stanford University", "type": "Research", "announced": "2023-01-15"},
                {"name": "HealthData-Mayo Clinic", "url": "https://healthdata.io/partnerships/mayo", "partner1": "HealthData Systems", "partner2": "Mayo Clinic", "type": "Healthcare", "announced": "2023-09-01"},
            ],
            "executive": [
                {"name": "John Smith", "url": "https://techcorp.com/leadership/john-smith", "title": "CEO", "company": "TechCorp Solutions", "tenure_years": 8, "background": "Former VP at Google"},
                {"name": "Maria Garcia", "url": "https://cloudnine.net/leadership/maria-garcia", "title": "CEO", "company": "CloudNine Infrastructure", "tenure_years": 5, "background": "Former CTO at Amazon"},
                {"name": "James Wilson", "url": "https://securenet.io/leadership/james-wilson", "title": "CEO", "company": "SecureNet Systems", "tenure_years": 6, "background": "Former CISO at IBM"},
                {"name": "Lisa Chen", "url": "https://aipioneers.com/leadership/lisa-chen", "title": "CEO & Founder", "company": "AI Pioneers Inc", "tenure_years": 4, "background": "PhD Stanford AI Lab"},
                {"name": "Robert Taylor", "url": "https://financeflow.com/leadership/robert-taylor", "title": "CEO", "company": "FinanceFlow Corp", "tenure_years": 10, "background": "Former Goldman Sachs MD"},
            ],
            "investor": [
                {"name": "Sequoia Capital", "url": "https://sequoiacap.com", "type": "Venture Capital", "aum": 85000000000, "focus": ["Technology", "Healthcare", "Consumer"]},
                {"name": "Andreessen Horowitz", "url": "https://a16z.com", "type": "Venture Capital", "aum": 35000000000, "focus": ["Technology", "Crypto", "Bio"]},
                {"name": "Benchmark", "url": "https://benchmark.com", "type": "Venture Capital", "aum": 5000000000, "focus": ["Technology", "Marketplace"]},
                {"name": "Accel Partners", "url": "https://accel.com", "type": "Venture Capital", "aum": 15000000000, "focus": ["Technology", "Enterprise"]},
                {"name": "Index Ventures", "url": "https://indexventures.com", "type": "Venture Capital", "aum": 10000000000, "focus": ["Technology", "Fintech"]},
            ],
            "competitor": [
                {"name": "TechCorp vs CloudGiant", "url": "https://techcorp.com/comparison/cloudgiant", "company1": "TechCorp Solutions", "company2": "CloudGiant Inc", "market": "Enterprise Software", "differentiator": "AI Integration"},
                {"name": "SecureNet vs CyberGuard", "url": "https://securenet.io/comparison/cyberguard", "company1": "SecureNet Systems", "company2": "CyberGuard Corp", "market": "Cybersecurity", "differentiator": "Zero Trust Architecture"},
                {"name": "DataFlow vs AnalyticsMax", "url": "https://dataflow.io/comparison/analyticsmax", "company1": "DataFlow Analytics", "company2": "AnalyticsMax Ltd", "market": "Business Intelligence", "differentiator": "Real-time Processing"},
            ],
            "market_segment": [
                {"name": "Enterprise Cloud Infrastructure", "url": "https://gartner.com/markets/cloud-infrastructure", "size": 150000000000, "growth_rate": 22.5, "key_players": ["AWS", "Azure", "GCP"]},
                {"name": "Cybersecurity Solutions", "url": "https://gartner.com/markets/cybersecurity", "size": 180000000000, "growth_rate": 15.3, "key_players": ["Palo Alto", "CrowdStrike", "Zscaler"]},
                {"name": "AI/ML Platforms", "url": "https://gartner.com/markets/ai-ml", "size": 50000000000, "growth_rate": 35.8, "key_players": ["OpenAI", "Google", "Microsoft"]},
                {"name": "Digital Health", "url": "https://gartner.com/markets/digital-health", "size": 200000000000, "growth_rate": 18.2, "key_players": ["Epic", "Cerner", "Teladoc"]},
            ],
            "feature": [
                {"name": "Real-time Analytics Dashboard", "url": "https://dataflow.io/features/realtime-dashboard", "product": "DataStream Analytics Suite", "category": "Analytics", "availability": "All Plans"},
                {"name": "AI-powered Threat Detection", "url": "https://securenet.io/features/ai-threat-detection", "product": "SecureVault Enterprise", "category": "Security", "availability": "Enterprise"},
                {"name": "Multi-cloud Orchestration", "url": "https://cloudnine.net/features/multi-cloud", "product": "CloudManager Pro", "category": "Infrastructure", "availability": "Pro+"},
                {"name": "Natural Language Processing", "url": "https://aipioneers.com/features/nlp", "product": "AI Assistant Platform", "category": "AI", "availability": "All Plans"},
            ],
            "pricing_tier": [
                {"name": "CloudManager Pro - Starter", "url": "https://cloudnine.net/pricing/starter", "product": "CloudManager Pro", "price": 99, "billing": "monthly", "features": ["5 instances", "Basic support"]},
                {"name": "CloudManager Pro - Business", "url": "https://cloudnine.net/pricing/business", "product": "CloudManager Pro", "price": 499, "billing": "monthly", "features": ["50 instances", "Priority support", "API access"]},
                {"name": "DataStream - Team", "url": "https://dataflow.io/pricing/team", "product": "DataStream Analytics Suite", "price": 199, "billing": "monthly", "features": ["10 users", "50GB data"]},
                {"name": "SecureVault - Enterprise", "url": "https://securenet.io/pricing/enterprise", "product": "SecureVault Enterprise", "price": 2999, "billing": "monthly", "features": ["Unlimited users", "24/7 support", "Custom integrations"]},
            ],
            "location": [
                {"name": "San Francisco Bay Area", "url": "https://maps.google.com/sf-bay-area", "type": "Tech Hub", "country": "USA", "companies_count": 15000, "talent_pool": "Very High"},
                {"name": "New York City", "url": "https://maps.google.com/nyc", "type": "Financial Hub", "country": "USA", "companies_count": 12000, "talent_pool": "High"},
                {"name": "Austin, Texas", "url": "https://maps.google.com/austin", "type": "Emerging Hub", "country": "USA", "companies_count": 5000, "talent_pool": "Growing"},
                {"name": "London", "url": "https://maps.google.com/london", "type": "Financial Hub", "country": "UK", "companies_count": 10000, "talent_pool": "High"},
                {"name": "Singapore", "url": "https://maps.google.com/singapore", "type": "Asia Hub", "country": "Singapore", "companies_count": 4000, "talent_pool": "High"},
            ],
            "event": [
                {"name": "TechCrunch Disrupt 2024", "url": "https://techcrunch.com/events/disrupt-2024", "type": "Conference", "date": "2024-10-28", "location": "San Francisco", "attendees": 10000},
                {"name": "AWS re:Invent 2024", "url": "https://reinvent.awsevents.com", "type": "Conference", "date": "2024-12-02", "location": "Las Vegas", "attendees": 65000},
                {"name": "Google I/O 2024", "url": "https://io.google/2024", "type": "Developer Conference", "date": "2024-05-14", "location": "Mountain View", "attendees": 7000},
                {"name": "CES 2025", "url": "https://ces.tech", "type": "Trade Show", "date": "2025-01-07", "location": "Las Vegas", "attendees": 180000},
            ],
            "publication": [
                {"name": "State of AI Report 2024", "url": "https://aiindex.stanford.edu/2024", "publisher": "Stanford HAI", "type": "Research Report", "date": "2024-04-15", "citations": 1500},
                {"name": "Cloud Computing Trends", "url": "https://gartner.com/cloud-trends-2024", "publisher": "Gartner", "type": "Industry Report", "date": "2024-03-20", "citations": 800},
                {"name": "Cybersecurity Outlook", "url": "https://mckinsey.com/cybersecurity-2024", "publisher": "McKinsey", "type": "White Paper", "date": "2024-06-01", "citations": 450},
                {"name": "FinTech Disruption Index", "url": "https://pwc.com/fintech-index-2024", "publisher": "PwC", "type": "Research Report", "date": "2024-02-28", "citations": 620},
            ],
            "certification": [
                {"name": "SOC 2 Type II", "url": "https://aicpa.org/soc2", "issuer": "AICPA", "category": "Security", "validity_years": 1, "holders": ["TechCorp Solutions", "SecureNet Systems"]},
                {"name": "ISO 27001", "url": "https://iso.org/27001", "issuer": "ISO", "category": "Information Security", "validity_years": 3, "holders": ["CloudNine Infrastructure", "DataFlow Analytics"]},
                {"name": "HIPAA Compliance", "url": "https://hhs.gov/hipaa", "issuer": "HHS", "category": "Healthcare", "validity_years": 1, "holders": ["HealthData Systems"]},
                {"name": "PCI DSS Level 1", "url": "https://pcisecuritystandards.org", "issuer": "PCI SSC", "category": "Payment Security", "validity_years": 1, "holders": ["FinanceFlow Corp"]},
            ],
            "award": [
                {"name": "Best Enterprise Software 2024", "url": "https://awards.techcrunch.com/enterprise-2024", "issuer": "TechCrunch", "category": "Enterprise", "year": 2024, "recipient": "TechCorp Solutions"},
                {"name": "Innovation in AI Award", "url": "https://aibreakthrough.com/awards-2024", "issuer": "AI Breakthrough", "category": "Artificial Intelligence", "year": 2024, "recipient": "AI Pioneers Inc"},
                {"name": "Top Cybersecurity Company", "url": "https://cybersecurityexcellence.com/2024", "issuer": "Cybersecurity Excellence", "category": "Security", "year": 2024, "recipient": "SecureNet Systems"},
                {"name": "Fastest Growing Startup", "url": "https://inc.com/5000/2024", "issuer": "Inc Magazine", "category": "Growth", "year": 2024, "recipient": "QuantumLeap Computing"},
            ],
        }

        entities = entities_by_type.get(entity_type, entities_by_type["company"])

        if not entities:
            return []

        result: List[Dict[str, Any]] = []
        for entity in entities[:depth]:
            result.append(entity.copy())

        if len(result) < depth:
            for i in range(len(result), depth):
                base = entities[i % len(entities)].copy()
                base["name"] = f"{base['name']} #{i + 1}"
                base["url"] = f"{base['url']}/{i + 1}"
                result.append(base)

        return result

    def _simulate_web_index_query(
        self,
        objective: str,
        entity_type: str,
        depth: int,
        exclude_list: List[str],
    ) -> List[Dict[str, Any]]:
        all_entities = self._build_entity_index(entity_type, depth)

        filtered = [e for e in all_entities if e["url"] not in exclude_list]

        objective_lower = objective.lower()

        keywords_found: List[str] = []
        for keyword in ["ai", "artificial intelligence", "machine learning", "ml"]:
            if keyword in objective_lower:
                keywords_found.append("ai")
                break

        if "fintech" in objective_lower or "finance" in objective_lower or "financial" in objective_lower:
            keywords_found.append("fintech")
        if "health" in objective_lower or "medical" in objective_lower or "healthcare" in objective_lower:
            keywords_found.append("health")
        if "security" in objective_lower or "cyber" in objective_lower:
            keywords_found.append("security")
        if "cloud" in objective_lower:
            keywords_found.append("cloud")
        if "enterprise" in objective_lower:
            keywords_found.append("enterprise")
        if "startup" in objective_lower:
            keywords_found.append("startup")

        if keywords_found:
            scored_entities: List[Tuple[Dict[str, Any], int]] = []
            for entity in filtered:
                score = 0
                entity_str = str(entity).lower()

                for keyword in keywords_found:
                    if keyword in entity_str:
                        score += 1
                    industry = entity.get("industry", "").lower()
                    if keyword in industry:
                        score += 2

                scored_entities.append((entity, score))

            scored_entities.sort(key=lambda x: x[1], reverse=True)
            filtered = [e[0] for e in scored_entities]

        return filtered[:depth]

    def _evaluate_condition(
        self, candidate: Dict[str, Any], condition: MatchCondition
    ) -> bool:
        field_value = candidate.get(condition.field)

        if condition.operator == "exists":
            return field_value is not None

        if condition.operator == "not_exists":
            return field_value is None

        if field_value is None:
            return False

        if condition.operator == "equals":
            return str(field_value).lower() == str(condition.value).lower()

        if condition.operator == "contains":
            return str(condition.value).lower() in str(field_value).lower()

        if condition.operator == "starts_with":
            return str(field_value).lower().startswith(str(condition.value).lower())

        if condition.operator == "ends_with":
            return str(field_value).lower().endswith(str(condition.value).lower())

        if condition.operator == "regex":
            try:
                return bool(re.search(condition.value, str(field_value), re.IGNORECASE))
            except re.error as e:
                logger.warning("Invalid regex pattern '%s': %s", condition.value, e)
                return False

        if condition.operator in ["gt", "lt", "gte", "lte"]:
            try:
                num_value = float(field_value)
                num_condition = float(condition.value)

                if condition.operator == "gt":
                    return num_value > num_condition
                elif condition.operator == "lt":
                    return num_value < num_condition
                elif condition.operator == "gte":
                    return num_value >= num_condition
                elif condition.operator == "lte":
                    return num_value <= num_condition
            except (ValueError, TypeError):
                return False

        return False

    def _evaluate_all_conditions(
        self, candidate: Dict[str, Any], conditions: List[MatchCondition]
    ) -> Tuple[bool, Dict[str, bool]]:
        if not conditions:
            return True, {}

        results: Dict[str, bool] = {}
        and_results: List[bool] = []
        or_results: List[bool] = []

        for condition in conditions:
            result = self._evaluate_condition(candidate, condition)
            results[condition.field] = result

            if condition.gate == "AND":
                and_results.append(result)
            else:
                or_results.append(result)

        and_pass = all(and_results) if and_results else True
        or_pass = any(or_results) if or_results else True

        final_result = and_pass and or_pass

        return final_result, results

    async def _enrich_candidate(
        self, candidate: Dict[str, Any], enrichment_schema: Dict[str, Any]
    ) -> Dict[str, Any]:
        return await self.enrichment_framework.enrich_entity(candidate, enrichment_schema)

    async def _batch_save_candidates(self, candidates: List[Candidate]) -> None:
        if not candidates:
            return

        for i in range(0, len(candidates), self.batch_size):
            batch = candidates[i : i + self.batch_size]
            self.db.add_all(batch)
            await self.db.flush()

    async def execute_run(self, run: FindAllRun) -> FindAllRun:
        async with self._run_semaphore:
            run.status = "running"  # type: ignore[assignment]
            run.started_at = datetime.now(timezone.utc)  # type: ignore[assignment]
            await self.db.commit()

            try:
                processor_str = str(run.processor) if run.processor is not None else "base"  # type: ignore[truthy-bool]
                depth = self.processor_depths.get(processor_str, 50)
                exclude_list_val: List[str] = run.exclude_list if isinstance(run.exclude_list, list) else []
                raw_candidates = self._simulate_web_index_query(
                    str(run.objective),
                    str(run.entity_type),
                    depth,
                    exclude_list_val
                )

                match_conditions_val = run.match_conditions if isinstance(run.match_conditions, list) else []
                conditions = [MatchCondition(**c) for c in match_conditions_val]

                matched_count = 0
                candidates_to_save: List[Candidate] = []

                for raw_candidate in raw_candidates:
                    if await self._check_cancellation(run):
                        run.termination_reason = "user_cancelled"  # type: ignore[assignment]
                        break

                    candidate_id = self._generate_candidate_id()

                    is_match, condition_results = self._evaluate_all_conditions(raw_candidate, conditions)

                    match_status = "matched" if is_match else "unmatched"

                    enrichment: Dict[str, Any] = {}
                    enrichment_schema_val: Dict[str, Any] = run.enrichment_schema if isinstance(run.enrichment_schema, dict) else {}  # type: ignore[assignment]
                    if is_match and bool(enrichment_schema_val):
                        enrichment = await self._enrich_candidate(raw_candidate, enrichment_schema_val)

                    candidate = Candidate(
                        candidate_id=candidate_id,
                        findall_run_id=run.id,
                        name=raw_candidate["name"],
                        url=raw_candidate["url"],
                        match_status=match_status,
                        output=raw_candidate,
                        basis={
                            "source": "web_index",
                            "confidence": "high" if is_match else "medium",
                            "verification_method": "automated_matching"
                        },
                        enrichment=enrichment,
                        condition_results=condition_results,
                        processed_at=datetime.now(timezone.utc),
                        enriched_at=datetime.now(timezone.utc) if enrichment else None
                    )

                    candidates_to_save.append(candidate)

                    run.generated_count = (run.generated_count or 0) + 1  # type: ignore[assignment]
                    if is_match:
                        matched_count += 1
                        run.matched_count = (run.matched_count or 0) + 1  # type: ignore[assignment]
                        if enrichment:
                            run.enriched_count = (run.enriched_count or 0) + 1  # type: ignore[assignment]
                    else:
                        run.unmatched_count = (run.unmatched_count or 0) + 1  # type: ignore[assignment]

                    await self.db.flush()

                    if len(candidates_to_save) >= self.batch_size:
                        await self._batch_save_candidates(candidates_to_save)
                        candidates_to_save = []

                    match_limit_val = int(run.match_limit) if run.match_limit is not None else 100  # type: ignore[arg-type]
                    if matched_count >= match_limit_val:
                        run.termination_reason = "match_limit_met"  # type: ignore[assignment]
                        break

                if candidates_to_save:
                    await self._batch_save_candidates(candidates_to_save)

                termination_reason_val = str(run.termination_reason) if run.termination_reason is not None else ""  # type: ignore[truthy-bool]
                if not termination_reason_val:
                    if str(run.status) == "cancelled":
                        run.termination_reason = "user_cancelled"  # type: ignore[assignment]
                    else:
                        generated_count_val = int(run.generated_count) if run.generated_count is not None else 0  # type: ignore[arg-type]
                        matched_count_val = int(run.matched_count) if run.matched_count is not None else 0  # type: ignore[arg-type]
                        if generated_count_val >= depth:
                            run.termination_reason = "candidates_exhausted"  # type: ignore[assignment]
                        elif matched_count_val > 0 and generated_count_val > 0:
                            match_rate = matched_count_val / generated_count_val
                            if match_rate < LOW_MATCH_RATE_THRESHOLD:
                                run.termination_reason = "low_match_rate"  # type: ignore[assignment]

                if str(run.status) != "cancelled":
                    run.status = "completed"  # type: ignore[assignment]
                run.completed_at = datetime.now(timezone.utc)  # type: ignore[assignment]
                await self.db.commit()

            except Exception as e:
                logger.error("Execute run failed: %s", str(e), exc_info=True)
                run.status = "failed"  # type: ignore[assignment]
                run.error_message = str(e)  # type: ignore[assignment]
                run.completed_at = datetime.now(timezone.utc)  # type: ignore[assignment]
                await self.db.commit()

            return run

    async def extend_run(
        self, findall_id: str, user_id: int, additional_limit: int
    ) -> FindAllRun:
        run = await self.get_run(findall_id)
        if run is None:
            raise ValueError("Run not found")

        if run.user_id != user_id:  # type: ignore[comparison-overlap]
            raise PermissionError("User does not own this run")

        if str(run.status) != "completed":
            raise ValueError("Can only extend completed runs")

        if str(run.termination_reason) == "match_limit_met":
            current_limit = int(run.match_limit) if run.match_limit is not None else 100  # type: ignore[arg-type]
            run.match_limit = current_limit + additional_limit  # type: ignore[assignment]
            run.status = "queued"  # type: ignore[assignment]
            run.termination_reason = None  # type: ignore[assignment]
            await self.db.commit()

            return await self.execute_run(run)

        return run

    async def ingest_prompt(
        self, prompt: str, context: Optional[str] = None
    ) -> FindAllIngestResponse:
        objective = prompt

        entity_type = "company"
        entity_keywords: Dict[str, List[str]] = {
            "person": ["person", "people", "executive", "ceo", "founder", "leader"],
            "product": ["product", "software", "tool", "platform", "solution"],
            "service": ["service", "consulting", "implementation", "support"],
            "technology": ["technology", "framework", "library", "protocol"],
            "patent": ["patent", "intellectual property", "ip"],
            "funding_round": ["funding", "investment", "round", "raise"],
            "acquisition": ["acquisition", "acquire", "merger", "buyout"],
            "partnership": ["partnership", "alliance", "collaboration"],
            "investor": ["investor", "vc", "venture capital", "fund"],
            "event": ["event", "conference", "summit", "webinar"],
        }

        prompt_lower = prompt.lower()
        for etype, keywords in entity_keywords.items():
            if any(kw in prompt_lower for kw in keywords):
                entity_type = etype
                break

        conditions: List[MatchCondition] = []

        revenue_patterns = [
            (r'revenue\s*(?:over|above|greater than|more than|>|at least)\s*\$?(\d+(?:,\d{3})*(?:\.\d+)?)\s*(million|billion|m|b)?', "gt"),
            (r'revenue\s*(?:under|below|less than|<)\s*\$?(\d+(?:,\d{3})*(?:\.\d+)?)\s*(million|billion|m|b)?', "lt"),
            (r'revenue\s*(?:between)\s*\$?(\d+(?:,\d{3})*(?:\.\d+)?)\s*(million|billion|m|b)?\s*(?:and|to|-)\s*\$?(\d+(?:,\d{3})*(?:\.\d+)?)\s*(million|billion|m|b)?', "between"),
        ]

        for pattern, op_type in revenue_patterns:
            revenue_match = re.search(pattern, prompt_lower)
            if revenue_match:
                if op_type == "between":
                    min_amount = float(revenue_match.group(1).replace(",", ""))
                    min_mult = revenue_match.group(2)
                    max_amount = float(revenue_match.group(3).replace(",", ""))
                    max_mult = revenue_match.group(4)

                    if min_mult in ["million", "m"]:
                        min_amount *= 1000000
                    elif min_mult in ["billion", "b"]:
                        min_amount *= 1000000000

                    if max_mult in ["million", "m"]:
                        max_amount *= 1000000
                    elif max_mult in ["billion", "b"]:
                        max_amount *= 1000000000

                    conditions.append(MatchCondition(field="revenue", operator="gte", value=min_amount))
                    conditions.append(MatchCondition(field="revenue", operator="lte", value=max_amount))
                else:
                    amount = float(revenue_match.group(1).replace(",", ""))
                    multiplier = revenue_match.group(2)
                    if multiplier in ["million", "m"]:
                        amount *= 1000000
                    elif multiplier in ["billion", "b"]:
                        amount *= 1000000000
                    conditions.append(MatchCondition(field="revenue", operator=op_type, value=amount))
                break

        if "startup" in prompt_lower:
            conditions.append(MatchCondition(field="size", operator="equals", value="Startup"))
        elif "enterprise" in prompt_lower:
            conditions.append(MatchCondition(field="size", operator="equals", value="Enterprise"))

        industry_keywords: Dict[str, str] = {
            "tech": "Technology",
            "ai": "Artificial Intelligence",
            "fintech": "FinTech",
            "health": "HealthTech",
            "bio": "Biotech",
            "cyber": "Cybersecurity",
            "cloud": "Cloud Computing",
            "edtech": "EdTech",
            "cleantech": "CleanTech",
            "retail": "Retail Technology",
            "supply chain": "Supply Chain",
            "media": "Media",
            "robotics": "Robotics",
            "aerospace": "Aerospace",
            "quantum": "Quantum Computing",
            "real estate": "Real Estate Tech",
            "agtech": "AgTech",
            "insurtech": "InsurTech",
            "legaltech": "LegalTech",
        }

        matched_industries: List[str] = []
        for keyword, industry in industry_keywords.items():
            if keyword in prompt_lower and industry not in matched_industries:
                matched_industries.append(industry)

        for industry in matched_industries:
            conditions.append(MatchCondition(field="industry", operator="contains", value=industry, gate="OR"))

        enrichment_schema: Dict[str, EnrichmentField] = {
            "description": EnrichmentField(name="description", description="Company description", type="string"),
            "employee_count": EnrichmentField(name="employee_count", description="Number of employees", type="number"),
            "headquarters": EnrichmentField(name="headquarters", description="Company headquarters location", type="string"),
            "founded_year": EnrichmentField(name="founded_year", description="Year company was founded", type="number"),
            "website": EnrichmentField(name="website", description="Company website URL", type="string"),
            "linkedin_url": EnrichmentField(name="linkedin_url", description="LinkedIn company page", type="string"),
            "ceo": EnrichmentField(name="ceo", description="CEO name", type="string"),
            "annual_revenue": EnrichmentField(name="annual_revenue", description="Annual revenue", type="number"),
            "funding_stage": EnrichmentField(name="funding_stage", description="Current funding stage", type="string"),
            "total_funding": EnrichmentField(name="total_funding", description="Total funding raised", type="number"),
        }

        processor = "base"
        if "comprehensive" in prompt_lower or "deep" in prompt_lower:
            processor = "pro"
        elif "quick" in prompt_lower or "preview" in prompt_lower:
            processor = "preview"

        return FindAllIngestResponse(
            objective=objective,
            entity_type=entity_type,
            match_conditions=conditions,
            enrichment_schema=enrichment_schema,
            suggested_processor=processor
        )

    def format_run_response(self, run: FindAllRun) -> FindAllRunResponse:
        candidates: List[CandidateResponse] = []
        if hasattr(run, "candidates") and run.candidates:
            for c in run.candidates:
                candidates.append(CandidateResponse(
                    candidate_id=str(c.candidate_id),
                    name=str(c.name),
                    url=str(c.url),
                    match_status=str(c.match_status),
                    output=c.output if isinstance(c.output, dict) else {},
                    basis=c.basis if isinstance(c.basis, dict) else {},
                    enrichment=c.enrichment if isinstance(c.enrichment, dict) else {},
                    condition_results=c.condition_results if isinstance(c.condition_results, dict) else {},
                    processed_at=c.processed_at,  # type: ignore[arg-type]
                    enriched_at=c.enriched_at  # type: ignore[arg-type]
                ))

        match_conditions_val = run.match_conditions if isinstance(run.match_conditions, list) else []  # type: ignore[assignment]
        return FindAllRunResponse(
            findall_id=str(run.findall_id),
            status=str(run.status),
            objective=str(run.objective),
            entity_type=str(run.entity_type),
            match_conditions=match_conditions_val,
            match_limit=int(run.match_limit) if run.match_limit is not None else 100,  # type: ignore[arg-type]
            processor=str(run.processor) if run.processor is not None else "base",  # type: ignore[truthy-bool]
            metrics=FindAllMetrics(
                generated_count=int(run.generated_count) if run.generated_count is not None else 0,  # type: ignore[arg-type]
                matched_count=int(run.matched_count) if run.matched_count is not None else 0,  # type: ignore[arg-type]
                unmatched_count=int(run.unmatched_count) if run.unmatched_count is not None else 0,  # type: ignore[arg-type]
                enriched_count=int(run.enriched_count) if run.enriched_count is not None else 0  # type: ignore[arg-type]
            ),
            termination_reason=str(run.termination_reason) if run.termination_reason is not None else None,  # type: ignore[truthy-bool]
            error_message=str(run.error_message) if run.error_message is not None else None,  # type: ignore[truthy-bool]
            created_at=run.created_at,  # type: ignore[arg-type]
            started_at=run.started_at,  # type: ignore[arg-type]
            completed_at=run.completed_at,  # type: ignore[arg-type]
            candidates=candidates
        )
