#!/usr/bin/env python3
"""Build a single Docker-loadable archive from a verified static Linux binary.

No registry, daemon, go runtime or external service is required for the archive.
Equivalent payload/config to the scratch stage of the Dockerfile. It does not
execute the container. Use `crane validate --tarball ...` and `docker load`.
"""
import argparse, hashlib, io, json, pathlib, struct, tarfile

def digest(b): return hashlib.sha256(b).hexdigest()
def add(tf, name, data=None, mode=0o755, uid=0, gid=0):
    info=tarfile.TarInfo(name); info.mode=mode; info.uid=uid; info.gid=gid; info.mtime=0
    if data is None: info.type=tarfile.DIRTYPE; tf.addfile(info)
    else: info.size=len(data); tf.addfile(info,io.BytesIO(data))
def encode(x): return json.dumps(x,separators=(',',':'),sort_keys=True).encode()

def build(binary, cert, output, tag, arch):
    b=pathlib.Path(binary).read_bytes(); ca=pathlib.Path(cert).read_bytes()
    if b[:4]!=b'\x7fELF' or b[4:6]!=b'\x02\x01' or struct.unpack_from('<H',b,18)[0]!={'amd64':62,'arm64':183}[arch]: raise ValueError('binary is not a matching Linux ELF build')
    if b'-----BEGIN CERTIFICATE-----' not in ca: raise ValueError('CA bundle not valid')
    buf=io.BytesIO()
    with tarfile.open(fileobj=buf,mode='w',format=tarfile.USTAR_FORMAT) as layer:
        for d in ['usr','usr/local','usr/local/bin','etc','etc/ssl','etc/ssl/certs']: add(layer,d)
        add(layer,'data',mode=0o700,uid=65532,gid=65532)
        add(layer,'usr/local/bin/db-gateway',b,0o755)
        add(layer,'etc/ssl/certs/ca-certificates.crt',ca,0o644)
    layer_bytes=buf.getvalue(); layer_digest=digest(layer_bytes); layer_name=layer_digest+'/layer.tar'
    config={'architecture':arch,'os':'linux','config':{'User':'65532:65532','Entrypoint':['/usr/local/bin/db-gateway','-listen','0.0.0.0:8080','-db','/data/config.db'],'ExposedPorts':{str(p)+'/tcp':{} for p in [8080,15432,16379,27017,19000,18123]},'Volumes':{'/data':{}},'Labels':{'org.opencontainers.image.title':'DB Gateway','org.opencontainers.image.version':'0.2.0','org.opencontainers.image.source':'https://github.com/nguyen-vti/db-gateway'}},'rootfs':{'type':'layers','diff_ids':['sha256:'+layer_digest]},'history':[{'created_by':'DB Gateway static scratch image'}]}
    config_bytes=encode(config); config_name=digest(config_bytes)+'.json'
    manifest=encode([{'Config':config_name,'RepoTags':[tag],'Layers':[layer_name]}])
    with tarfile.open(output,mode='w',format=tarfile.USTAR_FORMAT) as archive:
        add(archive,config_name,config_bytes,0o644); add(archive,layer_digest);add(archive,layer_name,layer_bytes,0o644);add(archive,'manifest.json',manifest,0o644)
    print('Image archive:',output,'tag:',tag,'platform: linux/'+arch,'binary SHA256:',digest(b))
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--binary',required=True);p.add_argument('--ca',default='/etc/ssl/certs/ca-certificates.crt');p.add_argument('--output',required=True);p.add_argument('--tag',default='db-gateway:0.2.0');p.add_argument('--arch',choices=['amd64','arm64'],default='amd64');a=p.parse_args();build(a.binary,a.ca,a.output,a.tag,a.arch)
