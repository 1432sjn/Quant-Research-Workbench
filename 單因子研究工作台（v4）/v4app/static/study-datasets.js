export function availableStudySplits(splits,datasets){
  const ids=new Set(datasets.map(d=>d.id));
  return splits.filter(s=>ids.has(s.dataset_id));
}
export function replacementSplit(original,splits,datasets){
  const byId=new Map(splits.map(s=>[s.id,s]));
  return availableStudySplits(splits,datasets).find(candidate=>{
    const seen=new Set();let current=candidate;
    while(current&&!seen.has(current.id)){
      if(current.parent_split_id===original)return true;
      seen.add(current.id);current=byId.get(current.parent_split_id);
    }
    return false;
  });
}
