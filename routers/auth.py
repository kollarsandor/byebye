from datetime import datetime, timedelta
from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, status, Request
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.database import get_db
from app.auth import (
    get_password_hash,
    verify_password,
    create_access_token,
    generate_api_key,
    hash_api_key,
    get_current_user,
)
from app.config import settings
from app.models.user import User, APIKey
from app.schemas.auth import (
    UserCreate,
    UserResponse,
    UserLogin,
    TokenResponse,
    APIKeyCreate,
    APIKeyResponse,
    APIKeyCreateResponse,
)
from app.security import (
    PasswordPolicy,
    PasswordPolicyError,
    AccountLockout,
    AuditLogger,
)


router = APIRouter(prefix="/auth", tags=["Authentication"])


def get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        return real_ip
    if request.client:
        return request.client.host
    return "unknown"


def get_user_agent(request: Request) -> Optional[str]:
    return request.headers.get("user-agent")


@router.post("/register", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def register_user(
    user_data: UserCreate,
    request: Request,
    db: AsyncSession = Depends(get_db)
) -> UserResponse:
    try:
        PasswordPolicy.validate(user_data.password)
    except PasswordPolicyError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "message": "Password does not meet security requirements",
                "errors": e.errors
            }
        )
    
    result = await db.execute(
        select(User).where(User.email == user_data.email)
    )
    existing_user = result.scalar_one_or_none()
    
    if existing_user:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="User with this email already exists"
        )
    
    hashed_password = get_password_hash(user_data.password)
    
    user = User(
        email=user_data.email,
        hashed_password=hashed_password,
        full_name=user_data.full_name,
        balance=1000.0
    )
    
    db.add(user)
    await db.commit()
    await db.refresh(user)
    
    await AuditLogger.log_registration(
        user_id=int(user.id),  # type: ignore[arg-type]
        email=str(user.email),
        ip_address=get_client_ip(request),
        user_agent=get_user_agent(request)
    )
    
    return UserResponse.model_validate(user)


@router.post("/login", response_model=TokenResponse)
async def login(
    credentials: UserLogin,
    request: Request,
    db: AsyncSession = Depends(get_db)
) -> TokenResponse:
    client_ip = get_client_ip(request)
    user_agent = get_user_agent(request)
    lockout_identifier = f"{credentials.email}:{client_ip}"
    
    if await AccountLockout.is_locked(lockout_identifier):
        remaining = await AccountLockout.get_lockout_remaining(lockout_identifier)
        
        await AuditLogger.log_login_failure(
            email=credentials.email,
            reason="Account locked due to too many failed attempts",
            ip_address=client_ip,
            user_agent=user_agent
        )
        
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "message": "Account temporarily locked due to too many failed login attempts",
                "retry_after_seconds": remaining
            },
            headers={"Retry-After": str(remaining)} if remaining else None
        )
    
    result = await db.execute(
        select(User).where(User.email == credentials.email)
    )
    user = result.scalar_one_or_none()
    
    if not user or not verify_password(credentials.password, str(user.hashed_password)):
        await AccountLockout.record_failed_attempt(lockout_identifier)
        attempts_count = await AccountLockout.get_attempts_count(lockout_identifier)
        
        if await AccountLockout.is_locked(lockout_identifier):
            await AuditLogger.log_account_lockout(
                email=credentials.email,
                ip_address=client_ip,
                user_agent=user_agent,
                lockout_duration_minutes=AccountLockout.LOCKOUT_DURATION_MINUTES
            )
        
        await AuditLogger.log_login_failure(
            email=credentials.email,
            reason="Invalid credentials",
            ip_address=client_ip,
            user_agent=user_agent
        )
        
        remaining_attempts = AccountLockout.MAX_ATTEMPTS - attempts_count
        
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "message": "Invalid email or password",
                "attempts_remaining": remaining_attempts if remaining_attempts > 0 else 0
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    if not user.is_active:  # type: ignore[truthy-bool]
        await AuditLogger.log_login_failure(
            email=credentials.email,
            reason="Account disabled",
            ip_address=client_ip,
            user_agent=user_agent
        )
        
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="User account is disabled"
        )
    
    await AccountLockout.clear_failed_attempts(lockout_identifier)
    
    access_token = create_access_token(
        data={"sub": str(user.id)},
        expires_delta=timedelta(minutes=settings.access_token_expire_minutes)
    )
    
    await AuditLogger.log_login_success(
        user_id=int(user.id),  # type: ignore[arg-type]
        email=str(user.email),
        ip_address=client_ip,
        user_agent=user_agent
    )
    
    return TokenResponse(
        access_token=access_token,
        token_type="bearer",
        expires_in=settings.access_token_expire_minutes * 60
    )


@router.get("/me", response_model=UserResponse)
async def get_current_user_info(
    current_user: User = Depends(get_current_user)
) -> UserResponse:
    return UserResponse.model_validate(current_user)


@router.post("/api-keys", response_model=APIKeyCreateResponse, status_code=status.HTTP_201_CREATED)
async def create_api_key(
    key_data: APIKeyCreate,
    request: Request,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> APIKeyCreateResponse:
    raw_key = generate_api_key()
    hashed_key = hash_api_key(raw_key)
    
    expires_at = None
    if key_data.expires_in_days:
        expires_at = datetime.utcnow() + timedelta(days=key_data.expires_in_days)
    
    scopes = "*"
    if key_data.scopes:
        scopes = ",".join(key_data.scopes)
    
    api_key = APIKey(
        user_id=current_user.id,
        name=key_data.name,
        key_hash=hashed_key,
        key_prefix=raw_key[:10],
        expires_at=expires_at,
        scopes=scopes
    )
    
    db.add(api_key)
    await db.commit()
    await db.refresh(api_key)
    
    await AuditLogger.log_api_key_created(
        user_id=int(current_user.id),  # type: ignore[arg-type]
        key_id=int(api_key.id),  # type: ignore[arg-type]
        key_name=str(api_key.name),
        ip_address=get_client_ip(request),
        user_agent=get_user_agent(request)
    )
    
    return APIKeyCreateResponse(
        id=int(api_key.id),  # type: ignore[arg-type]
        name=str(api_key.name),
        key=raw_key,
        key_prefix=str(api_key.key_prefix),
        is_active=bool(api_key.is_active),  # type: ignore[arg-type]
        expires_at=api_key.expires_at,  # type: ignore[arg-type]
        last_used_at=api_key.last_used_at,  # type: ignore[arg-type]
        scopes=str(api_key.scopes),
        created_at=api_key.created_at  # type: ignore[arg-type]
    )


@router.get("/api-keys", response_model=List[APIKeyResponse])
async def list_api_keys(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> List[APIKeyResponse]:
    result = await db.execute(
        select(APIKey).where(APIKey.user_id == current_user.id).order_by(APIKey.created_at.desc())
    )
    api_keys = result.scalars().all()
    
    return [APIKeyResponse.model_validate(key) for key in api_keys]


@router.delete("/api-keys/{key_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_api_key(
    key_id: int,
    request: Request,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
) -> None:
    result = await db.execute(
        select(APIKey).where(APIKey.id == key_id, APIKey.user_id == current_user.id)
    )
    api_key = result.scalar_one_or_none()
    
    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="API key not found"
        )
    
    await db.delete(api_key)
    await db.commit()
    
    await AuditLogger.log_api_key_deleted(
        user_id=int(current_user.id),  # type: ignore[arg-type]
        key_id=key_id,
        ip_address=get_client_ip(request),
        user_agent=get_user_agent(request)
    )
