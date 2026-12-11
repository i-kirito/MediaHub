"""Displayable audit evidence; never infer a missing historical readback."""
from __future__ import annotations
import time
from .core import digest

LABELS = {'Name':'集名', 'Overview':'简介', 'SortName':'排序名', 'ForcedSortName':'固定排序名',
          'ProviderIds':'识别编号', 'People':'演职员', 'Path':'文件路径', 'IndexNumber':'集号',
          'ParentIndexNumber':'季号', 'ProductionYear':'年份'}
PUBLIC_FIELDS = set(LABELS) | {'Type','SeriesId','ParentId','IndexNumberEnd','PremiereDate',
    'EndDate','Genres','Tags','Taglines','OriginalTitle','OfficialRating','CommunityRating',
    'CriticRating','LockData','LockedFields','DisplayOrder','RunTimeTicks','Status'}

def value_for_audit(field, value):
    if field == 'People' and isinstance(value,list):
        return [{k:p[k] for k in ('Id','Name','Type','Role','ProviderIds') if k in p}
                for p in value if isinstance(p,dict)]
    if field in PUBLIC_FIELDS:
        return value
    # Unexpected DTO fields can contain media URLs, sessions or credentials.
    return {'value_not_exposed':True,'sha256':digest(value)}

def stage(detail, status):
    detail.setdefault('timeline',[]).append({'status':status,'time':time.time()})

def capture_readback(before, after, translated, volatile):
    keys = set(before) | set(after)
    priority = {'Name':0,'Overview':1,'SortName':2,'ForcedSortName':3}
    changed = sorted((k for k in keys if k not in volatile and before.get(k) != after.get(k)),
                     key=lambda k:(priority.get(k,4),k))
    changes = [{'field':k,'label':LABELS.get(k,k),
                'before':value_for_audit(k,before.get(k)),
                'after':value_for_audit(k,after.get(k)),
                'kind':'translation' if k in translated else 'sort' if 'Name' in translated and k in ('SortName','ForcedSortName') else 'unexpected'}
               for k in changed]
    allowed = set(translated) | set(volatile)
    if 'Name' in translated: allowed |= {'SortName','ForcedSortName'}
    unexpected = sorted(k for k in changed if k not in allowed)
    return {'version':1,'readback_at':time.time(),'readback_available':True,
        'readback':{k:after.get(k) for k in translated},'changes':changes,
        'field_matches':{k:after.get(k)==v for k,v in translated.items()},
        'unexpected_fields':unexpected,
        'preserved_fields':sorted(k for k in keys if k not in allowed and before.get(k)==after.get(k)),
        'excluded_fields':sorted(volatile), 'source_guard_matches':None,
        'sort_matches':None}

def public_record(row, full=True):
    d=row['detail'];before=d.get('before') or {};audit=d.get('audit') or {}
    translated=d.get('translated') or {};original=d.get('original') or {}
    result={k:row[k] for k in ('id','item_id','status','updated')}
    result.update({k:d.get(k) for k in ('title','source','official_fields','cache_hit','model','message','related_job_id')})
    result['context']={k:before.get(k) for k in ('Type','SeriesName','ParentIndexNumber','IndexNumber','ProductionYear','ProviderIds') if before.get(k) is not None}
    result['context']['library_id']=(d.get('guard') or {}).get('library_id')
    result['fields']=[{'field':k,'label':LABELS.get(k,k)} for k in translated]
    result['actual_changes']=[{'field':x['field'],'label':x['label'],'kind':x['kind']} for x in audit.get('changes',[])]
    result['evidence']='readback' if audit.get('readback_available') else 'legacy' if row['status']=='applied' else 'pending'
    if full:
        result.update(original=original,translated=translated,audit=audit,
            timeline=d.get('timeline') or [],unexpected_fields=d.get('unexpected_fields') or [])
        result['evidence_note']=('展示当次写入后保存的回读内容，不代表此刻 Emby 的实时状态。'
            if audit.get('readback_available') else
            '旧版记录仅保存原文、拟写入内容及总体核验状态；未保存逐字段回读、排序变化及过程时间，不能补作已核验。'
            if row['status']=='applied' else
            '尚无写入后的回读证据；拟写入内容不等于实际修改结果。')
    return result
