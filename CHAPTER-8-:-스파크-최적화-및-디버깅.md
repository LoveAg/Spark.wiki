## SparkConf로 스파크 설정하기
SparkConf객체는 SparkContext를 만들기 위해 필요하다.

```
// PO DECommonLib

var conf = new SparkConf(true).setAppName(getClass.getSimpleName)
conf.set("spark.serializable", "org.apache.spark.seriallzer.Kryoserlallzer")

var sc = new SparkContext(conf)
var sqlContext = new HiveContext(sc)	
```

- set()을 호출하여 설정 값들을 추가하고 SparkContext 생성자에 넣어 주면 된다.
- spark-submit 도구를 써서 동적으로 설정 가능하며 SparkConf가 만들어질 때 감지되고 값을 채우나 텅 빈 Conf를 만들어서 SC 생성자로 넘겨주더라도 잘 쓸 수 있다.
- spark-submit은 설정 값을 파일에서 읽는 것도 지원하며 기본 마스터 설정을 같은 것들을 여러 사용자가 공유할 수 있는 환경 설정에 유용하다. 
- conf/spark-defaults.conf 파일에서 공백으로 구분된 키와 값 쌍을 찾으며 설정 파일 위치 또한 --properties-file을 써서 변경할 수 있다.

- 우선순위 : 사용자 코드에서 set()을 직접 호출 > spark-submit에 전달되는 플래그들 > 설정 파일
- 거의 모든 설정이 SparkConf 생성 시에 설정 가능하지만 **데이터를 셔플하는 데에 쓸 로컬 저장 디렉터리를 지정하기 위해서는 SPARK_LOCAL_DIRS 환경 변수를 conf/spark-env.sh 안에 쉼표로 구분된 경로들로 익스포트 해야 한다.**

## 실행을 구선하는 것: 작업, 태스크, 작업 단계


