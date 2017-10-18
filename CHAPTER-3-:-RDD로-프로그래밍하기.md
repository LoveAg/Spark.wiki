### RDD(Reslient Distributed Dataset) 
*  분산되어 존재하는 데이터 요소들의 모임     
* 스파크에서의 모든 작업은 새로운 RDD를 만들거나 존재하는 RDD를 변형하거나 결과 계산을 위해 RDD에서 연산을 호출하는 것 중의 하나로 표현    
* 내부적으로는 자동으로 RDD에 있는 데이터들을 클러스터에 분배하며 클러스터 위에서 수행하는 연산들을 병렬화한다.    


### RDD 기초
* 분산되어 있는 변경 불가능한 객체 모음
* 트랜스포메이션(transformation) : 존재하는 RDD에서 새로운 RDD를 만들어 낸다. (ex. filter)
* 액션(action) : RDD를 기초로 결과 값을 계산하며 그 값을 드라이버 프로그램에 되돌려 주거나 외부 스토리지에 저장한다. (ex. first)
* 여유로운 방식(lazy evaluation) : 아무때나 새로운 RDD를 정의할 수는 있지만 처음 액션을 사용하는 시점에서 처리한다. 한번에 모든 트랜스포메이션끼리의 연계를 파악하여 결과 도출에 필요한 데이터만 연산한다.
* RDD.persist : 여러액션에서 RDD 하나를 재사용하고 싶을때 사용하여 계속 결과를 유지하도록 요청한다. (cache는 기본 스토리지 설정에서는 persist를 호출하는 것과 동일)


### RDD 생성하기
* RDD를 만드는 두가지 방법, 외부 데이터세트의 로드와 직접 만든 드라이버 프로그램에서 데이터 집합을 병렬화 하는 것을 제공한다.
> scala> val lines = sc.parallelize(List("pandas", "I like pandas"))     
> lines: org.apache.spark.rdd.RDD[String] = ParallelCollectionRDD[22] at parallelize at <console>:48     
> scala> lines.count      
> res3: Long = 2  
> scala> lines.first     
> res5: String = pandas

### RDD 연산
* 트랜스포메이션과 액션을 지원하며 RDD 반환할 경우 트랜스포메이션이고 그 외 다른 데이터 타입을 반환하다.     
 * * 트랜스포메이션 : 새로운 RDD를 만들어 돌려주는 연산 방식    
> inputRDD --- filter ---> errorsRDD ------ union ---> badLinesRDD (총 4개의 RDD가 생성됨)      
>          --- filter ---> warningsRDD ---- union --->  
> filter, union은 입력할 수 있는 RDD 개수가 다르지만 새로운 RDD를 생성한다. RDD 개수는 제한없이 입력할 수 있다.          
 * * 액션 : 드라이버 프로그램에 최종 결과 값을 되돌려 주거나 외부 저장소에 값을 기록하는 연산 방식(filter, collect, take 등)     
 | take : 데이터 일부를 가져온다.
 | collect : 작은 크기의 데이터세트의 RDD로 만든 후 분산이 아닌 로컬에서 데이터를 처리하고 싶을 때 사용하며 전체 데이터 세트가 사용하는 단일 컴퓨터의 메모리에 올라올 수 있을 정도의 크기여야 한다.     
| saveAsTextFile(), saveAsSequenceFile : 데이터 저장     

### 여유로운 수행 방식
* RDD에 대한 트랜스포메이션을 호출할 때 연산이 즉시 수행되는 것이 아니라 연산들을 그룹지어서 데이터를 전달해야 하는 횟수를 줄이기 위해 내부적으로 메타데이터에 이런 연산이 요청되었다는 사실만을 기록한다. 

### 스파크에 함수 전달하기
* 파이썬
* 스칼라     
  스칼라의 다른 함수형 API처럼 인라인(inline)으로 정의된 함수나 메소드에 대한 참조, 정적함수를 전달할 수 있다.    
전달하는 함수나 참조하는 데이터들이 직렬화 가능해야 한다.     
* 자바

### 많이 쓰이는 트랜스포메이션과 액션
* 기본 RDD
* * 데이터 요소 위주 트랜스포메이션 : map, filter, flatMap    
         - map : 함수를 받아 RDD의 각 데이터를 적용하고 결과 RDD에 각 데이터의 새 결과 값을 담는다.
         - filter : 함수를 받아 통과한 데이터만 RDD에 담아 리턴한다.
         - flatMap : 입력 데이터에 대해 여러개의 아웃풋 데이터를 생성해야 할 때 사용     
* * 가상 집합 연산 : distinct, union, intersection, subtract, cartesian
         - distinct 트랜스포메이션 : 중복 데이터 없이 유일성을 갖게 하며 단일 아이템인지를 비교하기 위해 네트워크로 데이터가 이리저리 전송되기 때문에 비싼 작업이다.    
         - union 연산 : 양쪽의 데이터를 합해서 되돌려 주며 중복을 유지한다.     
         - intersection : 양쪽 RDD에 동시에 존재하는 요소만 되돌려 준다.   
         - intersect : 다른 RDD를 인자로 받아 첫 번째 RDD의 항목 중 두 번째 RDD에 잇는 항목을 제외한 항목들을 가진 RDD를 되돌려 준다.     
         - cartesian : 두 RDD의 카테시안 곱    
* * 액션 : reduce, fold   
         - reduce : 인자로 두 개의 데이털르 합쳐 같은 타입 데이터 하나를 반환한다. RDD의 총합을 세거나 개수를 세거나 집계 연산을 수행할 수 있다.     
         - fold : 
