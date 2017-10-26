## 페어 RDD 생성   
- 페어 RDD를 만드는 방법은 다양하고 많은 포맷이 키/값 데이터를 곧바로 페어 RDD로 리턴한다.
- 일반 RDD를 키/값 쌍을 되돌려 주는 map() 함수를 이용하여 변환

* 여러 라인의 텍스트를 가진 RDD로 각 라인의 첫 단어를 키로 해서 데이터를 만드는 코드
> 파이썬 : pairs = lines.map(lambda x: (x.split(" ")[0], x))
> 스칼라 : val pairs = lines.map(x => (x.split(" ")(0), x))
--> 튜플로 리턴
--> 자바 : scala.Tuple2 클래스 사용       
- SparkContext.paralleize() 호출하여 페어 RDD를 생성, 자바는 SparkContext.parallelizePairs 호출    

## 페어 RDD의 트랜스포메이션
페어RDD는 기본RDD에서 가능한 모든 트랜스포메이션을 사용할 수 있으나 튜플을 가지므로 튜플을 처리하는 함수를 전달해야 한다.    

### 집합 연산
- reduceByKey : 여러 개의 병합 연산을 실행하는데 하나의 연산은 하나의 키에 대한 작업이 되고 각 작업은 동일 키에 대한 값을 하나로 합치게 된다. 
`scala> pairs1.mapValues(x => (x, 1)).reduceByKey((x,y)=>(x._1+y._1, x._2+y._2)).take(10)`
`res16: Array[(String, (Int, Int))] = Array((long,(1,1)), (coffee,(2,2)), (holden,(1,1)), (likes,(2,2)), (panda,(1,1)), (strings,(1,1)), (and,(1,1)))`
- foldByKey      
- combineByKey : 다른 결과 타입을 써서 동일 키의 값들을 합친다.(pdf 페이지 91 이미지 참고)   

### 병렬화 수준 최적화
- 모든 RDD는 고정된 개수의 파티션을 갖고 있으며 이것이 RDD에서 연산이 처리될 때 동시 작업의 수준을 결정하게 된다.    
- 스파크에 특정 개수의 파티션을 사용하라고 요청할 수 있다.
- repartition, coalesce를 통해 파티션닝을 변경
- reaprtition : 네트워크로 데이터 교환이 일어나며 나름 비용이 큰 작업이다.    
- coalesce : 파티션 개수를 줄이는 경우에 한해 데이터 이동이 발생하지 않는다.    

### 데이터 그룹화  
- groupByKey : 키를 사용해서 데이터를 그룹화     
- groupBy : 쌍을 이루지 않았거나 현재 키와 관계되지 않은 다른 조건을 써서 데이터를 그룹화   
- cogroup : 여러 RDD에 동일 키를 공유해 데이터를 그룹화    
 
### 조인
- 내부 조인 : 양쪽 RDD에 모두 존재하는 키만이 결과가 된다.    
- leftOuterJoin, rightOuterJoin : 양쪽 RDD에 모두 존재하지 않는 경우도 결과가 된다.     

### 데이터 정렬   
키에 대해 순서가 정의되어 있는 키/값 쌍들이라면 정렬이 가능하고 정렬하고 난 후에는 collect나 save 같은 함수 호출들은 결과가 정렬되어 나오게 된다.   
- sortByKey : 오름차순, 내림차순, 혹은 별도의 비교함수를 제공해줄 수 있다.     

## 페어 RDD에서 쓸 수 있는 액션
- countByKey, collectAsMap, lookup    

## 데이터 파티셔닝(고급)
- 파티셔닝은 조인 같은 키 중심의 연산에서 데이터세트가 여러 번 재활용될 때만 의미가 있다.    

### RDD의 파티셔너 정하기
- 스칼라와 자바에서는 RDD가 어떻게 파티션될지 partitioner 속성을 써서 결정할 수 있다.
- partitionBy를 통해 생성된 RDD를 나중의 연산에도 쓰고 싶다면 persist를 붙인다.

### 파티셔닝이 도움이 되는 연산들
- 네트워크를 통해 키별로 데이터를 셔플링 하는 과정이 포함된 종류의 연산들     

### 파티셔닝에 영향을 주는 연산들
- 스파크는 내부적으로 각각의 연산이 파티셔닝에 어떤 영향을 주는지 파악하고 있으며, 데이터를 파티션하는 연산에 의해 만들어진 RDD에는 자동적으로 Partitioner를 세팅한다.   

### 사용자 지정 파티셔너
스파크의 HashPartitioner나 RagnePartitioner는 다양한 상황에 적합하도록 구현되었지만, 추가로 사용자에게 자체적인 Partitioner 객체를 만들어서 어떤 식으로 파티셔닝을 수행할지 튜닝이 가능하도록 해준다.     
