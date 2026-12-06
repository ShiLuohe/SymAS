"""Validated daily-build configuration; partial overrides inherit checked defaults."""
import copy
import math
import tomllib
from pathlib import Path


DEFAULT_PATH=Path(__file__).resolve().parents[1]/'config/dataset.toml'
FIELD_TYPES={
    'pairing':dict.fromkeys(['start_gap_min_seconds','start_gap_max_seconds',
                           'transition_gap_min_seconds','transition_gap_max_seconds'],float),
    'revtr':{'require_reaches':bool,'allow_fallback':bool,'exclude_hop_types':list},
    'association':{'max_time_gap_seconds':float,'revtr_time_correction_seconds':float,'allow_revtr_site_proxy':bool,
                   'require_complete_as_paths':bool},
    'paths':{'max_graph_nodes':int},
    'bigquery':{'project':str,'max_scan_gib':float,'page_size':int},
    'local':{'memory_limit_gib':int,'threads':int},
}


def load_config(path=None):
    with DEFAULT_PATH.open('rb') as f:
        defaults=tomllib.load(f)
    if set(defaults)!=set(FIELD_TYPES) or any(
        not isinstance(defaults.get(section),dict) or set(defaults[section])!=set(fields)
        for section,fields in FIELD_TYPES.items()):
        raise ValueError('Default configuration has missing or unknown sections/keys')
    config=copy.deepcopy(defaults)
    if path is not None and Path(path).resolve()!=DEFAULT_PATH.resolve():
        with Path(path).open('rb') as f:
            overrides=tomllib.load(f)
        for section,values in overrides.items():
            if section not in defaults or not isinstance(values,dict):
                raise ValueError(f'Unknown configuration section: {section}')
            for key,value in values.items():
                if key not in defaults[section]:
                    raise ValueError(f'Unknown configuration key: {section}.{key}')
                config[section][key]=value
    for section,values in config.items():
        for key,value in values.items():
            expected=FIELD_TYPES[section][key]
            label=f'{section}.{key}'
            if expected is bool:
                valid=type(value) is bool
            elif expected in (int,float):
                valid=type(value) in (int,float) and math.isfinite(value)
                if expected is int:valid=valid and type(value) is int
            elif expected is list:
                valid=isinstance(value,list) and all(type(x) is int and x>=0 for x in value)
            else:
                valid=isinstance(value,str) and bool(value.strip())
            if not valid:raise ValueError(f'Invalid value for {label}: {value!r}')
    for group in ['start_gap','transition_gap']:
        low=config['pairing'][group+'_min_seconds'];high=config['pairing'][group+'_max_seconds']
        if not 0<=low<=high:raise ValueError(f'Invalid {group} window: {low}, {high}')
    if config['association']['max_time_gap_seconds']<0:
        raise ValueError('association.max_time_gap_seconds must be nonnegative')
    for section,key in [('paths','max_graph_nodes'),('bigquery','max_scan_gib'),
                        ('bigquery','page_size'),('local','memory_limit_gib'),('local','threads')]:
        if config[section][key]<=0:raise ValueError(f'{section}.{key} must be positive')
    return config
