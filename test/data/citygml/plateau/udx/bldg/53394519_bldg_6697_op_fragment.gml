<?xml version="1.0" encoding="UTF-8"?>
<core:CityModel xmlns:app="http://www.opengis.net/citygml/appearance/2.0" xmlns:bldg="http://www.opengis.net/citygml/building/2.0" xmlns:brid="http://www.opengis.net/citygml/bridge/2.0" xmlns:core="http://www.opengis.net/citygml/2.0" xmlns:dem="http://www.opengis.net/citygml/relief/2.0" xmlns:frn="http://www.opengis.net/citygml/cityfurniture/2.0" xmlns:gen="http://www.opengis.net/citygml/generics/2.0" xmlns:gml="http://www.opengis.net/gml" xmlns:grp="http://www.opengis.net/citygml/cityobjectgroup/2.0" xmlns:luse="http://www.opengis.net/citygml/landuse/2.0" xmlns:pbase="http://www.opengis.net/citygml/profiles/base/2.0" xmlns:sch="http://www.ascc.net/xml/schematron" xmlns:smil20="http://www.w3.org/2001/SMIL20/" xmlns:smil20lang="http://www.w3.org/2001/SMIL20/Language" xmlns:tex="http://www.opengis.net/citygml/texturedsurface/2.0" xmlns:tran="http://www.opengis.net/citygml/transportation/2.0" xmlns:tun="http://www.opengis.net/citygml/tunnel/2.0" xmlns:uro="https://www.geospatial.jp/iur/uro/3.2" xmlns:veg="http://www.opengis.net/citygml/vegetation/2.0" xmlns:wtr="http://www.opengis.net/citygml/waterbody/2.0" xmlns:xAL="urn:oasis:names:tc:ciq:xsdschema:xAL:2.0" xmlns:xlink="http://www.w3.org/1999/xlink" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="https://www.geospatial.jp/iur/uro/3.2 ../../schemas/iur/uro/3.2/urbanObject.xsd http://www.opengis.net/citygml/2.0 http://schemas.opengis.net/citygml/2.0/cityGMLBase.xsd http://www.opengis.net/citygml/landuse/2.0 http://schemas.opengis.net/citygml/landuse/2.0/landUse.xsd http://www.opengis.net/citygml/building/2.0 http://schemas.opengis.net/citygml/building/2.0/building.xsd http://www.opengis.net/citygml/transportation/2.0 http://schemas.opengis.net/citygml/transportation/2.0/transportation.xsd http://www.opengis.net/citygml/generics/2.0 http://schemas.opengis.net/citygml/generics/2.0/generics.xsd http://www.opengis.net/citygml/cityobjectgroup/2.0 http://schemas.opengis.net/citygml/cityobjectgroup/2.0/cityObjectGroup.xsd http://www.opengis.net/gml http://schemas.opengis.net/gml/3.1.1/base/gml.xsd http://www.opengis.net/citygml/appearance/2.0 http://schemas.opengis.net/citygml/appearance/2.0/appearance.xsd">
	<gml:boundedBy>
		<gml:Envelope srsName="http://www.opengis.net/def/crs/EPSG/0/6697" srsDimension="3">
			<gml:lowerCorner>35.67448425117855 139.7372336605908 0</gml:lowerCorner>
			<gml:upperCorner>35.68343396617228 139.7492151455265 169.007</gml:upperCorner>
		</gml:Envelope>
	</gml:boundedBy>
	<core:cityObjectMember>
		<bldg:Building gml:id="bldg_6d43fd47-c369-428d-b3ad-102bea3f2e14">
			<core:creationDate>2024-03-15</core:creationDate>
			<gen:stringAttribute name="延べ面積換算係数">
				<gen:value>1.00</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="大字・町コード">
				<gen:value>49</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="13+区市町村コード+大字・町コード+町・丁目コード">
				<gen:value>13101049000</gen:value>
			</gen:stringAttribute>
			<bldg:class codeSpace="../../codelists/Building_class.xml">3002</bldg:class>
			<bldg:usage codeSpace="../../codelists/Building_usage.xml">422</bldg:usage>
			<bldg:measuredHeight uom="m">27.6</bldg:measuredHeight>
			<bldg:storeysAboveGround>3</bldg:storeysAboveGround>
			<bldg:storeysBelowGround>1</bldg:storeysBelowGround>
			<bldg:lod0RoofEdge>
				<gml:MultiSurface>
					<gml:surfaceMember>
						<gml:Polygon>
							<gml:exterior>
								<gml:LinearRing>
									<gml:posList>35.68070282383946 139.74240823293002 0 35.68067853064534 139.74234694587264 0 35.68065694687892 139.74229272628705 0 35.6805688324855 139.74234530278022 0 35.680926271618894 139.7432446227388 0 35.68096420246188 139.74322204275717 0 35.681311791918446 139.74409685598823 0 35.68184444658986 139.74377885846914 0 35.68218167995948 139.74357752058356 0 35.682134810723504 139.74345947124093 0 35.6821229805807 139.74342976571558 0 35.68199609908962 139.74311051440168 0 35.68194977129512 139.7429939012165 0 35.68177141287047 139.74254511847394 0 35.68090477259672 139.74306235968834 0 35.680835235549004 139.7428872214799 0 35.680993535559715 139.74279280576505 0 35.6808811018032 139.74251000100978 0 35.6807697424462 139.7425765238292 0 35.68070282383946 139.74240823293002 0</gml:posList>
								</gml:LinearRing>
							</gml:exterior>
						</gml:Polygon>
					</gml:surfaceMember>
				</gml:MultiSurface>
			</bldg:lod0RoofEdge>
			<bldg:lod1Solid>
				<gml:Solid>
					<gml:exterior>
						<gml:CompositeSurface>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68070282383946 139.74240823293002 23.027 35.6807697424462 139.7425765238292 23.027 35.6808811018032 139.74251000100978 23.027 35.680993535559715 139.74279280576505 23.027 35.680835235549004 139.7428872214799 23.027 35.68090477259672 139.74306235968834 23.027 35.68177141287047 139.74254511847394 23.027 35.68194977129512 139.7429939012165 23.027 35.68199609908962 139.74311051440168 23.027 35.6821229805807 139.74342976571558 23.027 35.682134810723504 139.74345947124093 23.027 35.68218167995948 139.74357752058356 23.027 35.68184444658986 139.74377885846914 23.027 35.681311791918446 139.74409685598823 23.027 35.68096420246188 139.74322204275717 23.027 35.680926271618894 139.7432446227388 23.027 35.6805688324855 139.74234530278022 23.027 35.68065694687892 139.74229272628705 23.027 35.68067853064534 139.74234694587264 23.027 35.68070282383946 139.74240823293002 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68070282383946 139.74240823293002 23.027 35.68067853064534 139.74234694587264 23.027 35.68067853064534 139.74234694587264 39.227000000000004 35.68070282383946 139.74240823293002 39.227000000000004 35.68070282383946 139.74240823293002 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68067853064534 139.74234694587264 23.027 35.68065694687892 139.74229272628705 23.027 35.68065694687892 139.74229272628705 39.227000000000004 35.68067853064534 139.74234694587264 39.227000000000004 35.68067853064534 139.74234694587264 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68065694687892 139.74229272628705 23.027 35.6805688324855 139.74234530278022 23.027 35.6805688324855 139.74234530278022 39.227000000000004 35.68065694687892 139.74229272628705 39.227000000000004 35.68065694687892 139.74229272628705 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.6805688324855 139.74234530278022 23.027 35.680926271618894 139.7432446227388 23.027 35.680926271618894 139.7432446227388 39.227000000000004 35.6805688324855 139.74234530278022 39.227000000000004 35.6805688324855 139.74234530278022 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.680926271618894 139.7432446227388 23.027 35.68096420246188 139.74322204275717 23.027 35.68096420246188 139.74322204275717 39.227000000000004 35.680926271618894 139.7432446227388 39.227000000000004 35.680926271618894 139.7432446227388 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68096420246188 139.74322204275717 23.027 35.681311791918446 139.74409685598823 23.027 35.681311791918446 139.74409685598823 39.227000000000004 35.68096420246188 139.74322204275717 39.227000000000004 35.68096420246188 139.74322204275717 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.681311791918446 139.74409685598823 23.027 35.68184444658986 139.74377885846914 23.027 35.68184444658986 139.74377885846914 39.227000000000004 35.681311791918446 139.74409685598823 39.227000000000004 35.681311791918446 139.74409685598823 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68184444658986 139.74377885846914 23.027 35.68218167995948 139.74357752058356 23.027 35.68218167995948 139.74357752058356 39.227000000000004 35.68184444658986 139.74377885846914 39.227000000000004 35.68184444658986 139.74377885846914 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68218167995948 139.74357752058356 23.027 35.682134810723504 139.74345947124093 23.027 35.682134810723504 139.74345947124093 39.227000000000004 35.68218167995948 139.74357752058356 39.227000000000004 35.68218167995948 139.74357752058356 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.682134810723504 139.74345947124093 23.027 35.6821229805807 139.74342976571558 23.027 35.6821229805807 139.74342976571558 39.227000000000004 35.682134810723504 139.74345947124093 39.227000000000004 35.682134810723504 139.74345947124093 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.6821229805807 139.74342976571558 23.027 35.68199609908962 139.74311051440168 23.027 35.68199609908962 139.74311051440168 39.227000000000004 35.6821229805807 139.74342976571558 39.227000000000004 35.6821229805807 139.74342976571558 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68199609908962 139.74311051440168 23.027 35.68194977129512 139.7429939012165 23.027 35.68194977129512 139.7429939012165 39.227000000000004 35.68199609908962 139.74311051440168 39.227000000000004 35.68199609908962 139.74311051440168 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68194977129512 139.7429939012165 23.027 35.68177141287047 139.74254511847394 23.027 35.68177141287047 139.74254511847394 39.227000000000004 35.68194977129512 139.7429939012165 39.227000000000004 35.68194977129512 139.7429939012165 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68177141287047 139.74254511847394 23.027 35.68090477259672 139.74306235968834 23.027 35.68090477259672 139.74306235968834 39.227000000000004 35.68177141287047 139.74254511847394 39.227000000000004 35.68177141287047 139.74254511847394 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68090477259672 139.74306235968834 23.027 35.680835235549004 139.7428872214799 23.027 35.680835235549004 139.7428872214799 39.227000000000004 35.68090477259672 139.74306235968834 39.227000000000004 35.68090477259672 139.74306235968834 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.680835235549004 139.7428872214799 23.027 35.680993535559715 139.74279280576505 23.027 35.680993535559715 139.74279280576505 39.227000000000004 35.680835235549004 139.7428872214799 39.227000000000004 35.680835235549004 139.7428872214799 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.680993535559715 139.74279280576505 23.027 35.6808811018032 139.74251000100978 23.027 35.6808811018032 139.74251000100978 39.227000000000004 35.680993535559715 139.74279280576505 39.227000000000004 35.680993535559715 139.74279280576505 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.6808811018032 139.74251000100978 23.027 35.6807697424462 139.7425765238292 23.027 35.6807697424462 139.7425765238292 39.227000000000004 35.6808811018032 139.74251000100978 39.227000000000004 35.6808811018032 139.74251000100978 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.6807697424462 139.7425765238292 23.027 35.68070282383946 139.74240823293002 23.027 35.68070282383946 139.74240823293002 39.227000000000004 35.6807697424462 139.7425765238292 39.227000000000004 35.6807697424462 139.7425765238292 23.027</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68070282383946 139.74240823293002 39.227000000000004 35.68067853064534 139.74234694587264 39.227000000000004 35.68065694687892 139.74229272628705 39.227000000000004 35.6805688324855 139.74234530278022 39.227000000000004 35.680926271618894 139.7432446227388 39.227000000000004 35.68096420246188 139.74322204275717 39.227000000000004 35.681311791918446 139.74409685598823 39.227000000000004 35.68184444658986 139.74377885846914 39.227000000000004 35.68218167995948 139.74357752058356 39.227000000000004 35.682134810723504 139.74345947124093 39.227000000000004 35.6821229805807 139.74342976571558 39.227000000000004 35.68199609908962 139.74311051440168 39.227000000000004 35.68194977129512 139.7429939012165 39.227000000000004 35.68177141287047 139.74254511847394 39.227000000000004 35.68090477259672 139.74306235968834 39.227000000000004 35.680835235549004 139.7428872214799 39.227000000000004 35.680993535559715 139.74279280576505 39.227000000000004 35.6808811018032 139.74251000100978 39.227000000000004 35.6807697424462 139.7425765238292 39.227000000000004 35.68070282383946 139.74240823293002 39.227000000000004</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:CompositeSurface>
					</gml:exterior>
				</gml:Solid>
			</bldg:lod1Solid>
			<bldg:address>
				<core:Address>
					<core:xalAddress>
						<xAL:AddressDetails>
							<xAL:Country>
								<xAL:CountryName>日本</xAL:CountryName>
								<xAL:Locality>
									<xAL:LocalityName Type="Town">東京都千代田区隼町</xAL:LocalityName>
								</xAL:Locality>
							</xAL:Country>
						</xAL:AddressDetails>
					</core:xalAddress>
				</core:Address>
			</bldg:address>
			<uro:bldgDataQualityAttribute>
				<uro:DataQualityAttribute>
					<uro:geometrySrcDescLod0 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod0>
					<uro:geometrySrcDescLod1 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod1>
					<uro:geometrySrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">999</uro:geometrySrcDescLod2>
					<uro:geometrySrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">999</uro:geometrySrcDescLod3>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">201</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">000</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">023</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">400</uro:thematicSrcDesc>
					<uro:appearanceSrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">99</uro:appearanceSrcDescLod2>
					<uro:appearanceSrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">99</uro:appearanceSrcDescLod3>
					<uro:lod1HeightType codeSpace="../../codelists/DataQualityAttribute_lod1HeightType.xml">2</uro:lod1HeightType>
					<uro:publicSurveyDataQualityAttribute>
						<uro:PublicSurveyDataQualityAttribute>
							<uro:srcScaleLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod0>
							<uro:srcScaleLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod1>
							<uro:publicSurveySrcDescLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod0>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">012</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">003</uro:publicSurveySrcDescLod1>
						</uro:PublicSurveyDataQualityAttribute>
					</uro:publicSurveyDataQualityAttribute>
				</uro:DataQualityAttribute>
			</uro:bldgDataQualityAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">100</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key100.xml">11</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">101</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key101.xml">1</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">102</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key102.xml">1</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">103</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key103.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">104</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key104.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">105</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key105.xml">9</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">106</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key106.xml">10</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:buildingDetailAttribute>
				<uro:BuildingDetailAttribute>
					<uro:buildingRoofEdgeArea uom="m2">12334.01185</uro:buildingRoofEdgeArea>
					<uro:fireproofStructureType codeSpace="../../codelists/BuildingDetailAttribute_fireproofStructureType.xml">1001</uro:fireproofStructureType>
					<uro:urbanPlanType codeSpace="../../codelists/Common_urbanPlanType.xml">21</uro:urbanPlanType>
					<uro:areaClassificationType codeSpace="../../codelists/Common_areaClassificationType.xml">22</uro:areaClassificationType>
					<uro:districtsAndZonesType codeSpace="../../codelists/Common_districtsAndZonesType.xml">10</uro:districtsAndZonesType>
					<uro:landUseType codeSpace="../../codelists/Common_landUseType.xml">214</uro:landUseType>
					<uro:detailedUsage codeSpace="../../codelists/BuildingDetailAttribute_detailedUsage.xml">1122</uro:detailedUsage>
					<uro:specifiedBuildingCoverageRate>80</uro:specifiedBuildingCoverageRate>
					<uro:specifiedFloorAreaRate>500</uro:specifiedFloorAreaRate>
					<uro:surveyYear>2021</uro:surveyYear>
				</uro:BuildingDetailAttribute>
			</uro:buildingDetailAttribute>
			<uro:buildingIDAttribute>
				<uro:BuildingIDAttribute>
					<uro:buildingID>13101-bldg-4856</uro:buildingID>
					<uro:prefecture codeSpace="../../codelists/Common_localPublicAuthorities.xml">13</uro:prefecture>
					<uro:city codeSpace="../../codelists/Common_localPublicAuthorities.xml">13101</uro:city>
				</uro:BuildingIDAttribute>
			</uro:buildingIDAttribute>
		</bldg:Building>
	</core:cityObjectMember>
	<core:cityObjectMember>
		<bldg:Building gml:id="bldg_ce1c96ba-c60f-47ba-b66d-d379e86d765d">
			<core:creationDate>2024-03-15</core:creationDate>
			<gen:stringAttribute name="延べ面積換算係数">
				<gen:value>1.00</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="大字・町コード">
				<gen:value>35</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="13+区市町村コード+大字・町コード+町・丁目コード">
				<gen:value>13101035000</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="地区計画">
				<gen:value>紀尾井町地区</gen:value>
			</gen:stringAttribute>
			<bldg:class codeSpace="../../codelists/Building_class.xml">3002</bldg:class>
			<bldg:usage codeSpace="../../codelists/Building_usage.xml">422</bldg:usage>
			<bldg:measuredHeight uom="m">28.9</bldg:measuredHeight>
			<bldg:storeysAboveGround>5</bldg:storeysAboveGround>
			<bldg:storeysBelowGround>0</bldg:storeysBelowGround>
			<bldg:lod0RoofEdge>
				<gml:MultiSurface>
					<gml:surfaceMember>
						<gml:Polygon>
							<gml:exterior>
								<gml:LinearRing>
									<gml:posList>35.68177021835933 139.73762773110192 0 35.68179942021621 139.7376244923583 0 35.681806618551995 139.73772203613487 0 35.6819468596016 139.73770651231098 0 35.68192480896886 139.7374080257111 0 35.681755366106614 139.73742678886907 0 35.68177021835933 139.73762773110192 0</gml:posList>
								</gml:LinearRing>
							</gml:exterior>
						</gml:Polygon>
					</gml:surfaceMember>
				</gml:MultiSurface>
			</bldg:lod0RoofEdge>
			<bldg:lod1Solid>
				<gml:Solid>
					<gml:exterior>
						<gml:CompositeSurface>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68177021835933 139.73762773110192 30.119 35.681755366106614 139.73742678886907 30.119 35.68192480896886 139.7374080257111 30.119 35.6819468596016 139.73770651231098 30.119 35.681806618551995 139.73772203613487 30.119 35.68179942021621 139.7376244923583 30.119 35.68177021835933 139.73762773110192 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68177021835933 139.73762773110192 30.119 35.68179942021621 139.7376244923583 30.119 35.68179942021621 139.7376244923583 47.919 35.68177021835933 139.73762773110192 47.919 35.68177021835933 139.73762773110192 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68179942021621 139.7376244923583 30.119 35.681806618551995 139.73772203613487 30.119 35.681806618551995 139.73772203613487 47.919 35.68179942021621 139.7376244923583 47.919 35.68179942021621 139.7376244923583 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.681806618551995 139.73772203613487 30.119 35.6819468596016 139.73770651231098 30.119 35.6819468596016 139.73770651231098 47.919 35.681806618551995 139.73772203613487 47.919 35.681806618551995 139.73772203613487 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.6819468596016 139.73770651231098 30.119 35.68192480896886 139.7374080257111 30.119 35.68192480896886 139.7374080257111 47.919 35.6819468596016 139.73770651231098 47.919 35.6819468596016 139.73770651231098 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68192480896886 139.7374080257111 30.119 35.681755366106614 139.73742678886907 30.119 35.681755366106614 139.73742678886907 47.919 35.68192480896886 139.7374080257111 47.919 35.68192480896886 139.7374080257111 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.681755366106614 139.73742678886907 30.119 35.68177021835933 139.73762773110192 30.119 35.68177021835933 139.73762773110192 47.919 35.681755366106614 139.73742678886907 47.919 35.681755366106614 139.73742678886907 30.119</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.68177021835933 139.73762773110192 47.919 35.68179942021621 139.7376244923583 47.919 35.681806618551995 139.73772203613487 47.919 35.6819468596016 139.73770651231098 47.919 35.68192480896886 139.7374080257111 47.919 35.681755366106614 139.73742678886907 47.919 35.68177021835933 139.73762773110192 47.919</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:CompositeSurface>
					</gml:exterior>
				</gml:Solid>
			</bldg:lod1Solid>
			<bldg:address>
				<core:Address>
					<core:xalAddress>
						<xAL:AddressDetails>
							<xAL:Country>
								<xAL:CountryName>日本</xAL:CountryName>
								<xAL:Locality>
									<xAL:LocalityName Type="Town">東京都千代田区紀尾井町</xAL:LocalityName>
								</xAL:Locality>
							</xAL:Country>
						</xAL:AddressDetails>
					</core:xalAddress>
				</core:Address>
			</bldg:address>
			<uro:bldgDataQualityAttribute>
				<uro:DataQualityAttribute>
					<uro:geometrySrcDescLod0 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod0>
					<uro:geometrySrcDescLod1 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod1>
					<uro:geometrySrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">999</uro:geometrySrcDescLod2>
					<uro:geometrySrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">999</uro:geometrySrcDescLod3>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">201</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">000</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">023</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">400</uro:thematicSrcDesc>
					<uro:appearanceSrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">99</uro:appearanceSrcDescLod2>
					<uro:appearanceSrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">99</uro:appearanceSrcDescLod3>
					<uro:lod1HeightType codeSpace="../../codelists/DataQualityAttribute_lod1HeightType.xml">2</uro:lod1HeightType>
					<uro:publicSurveyDataQualityAttribute>
						<uro:PublicSurveyDataQualityAttribute>
							<uro:srcScaleLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod0>
							<uro:srcScaleLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod1>
							<uro:publicSurveySrcDescLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod0>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">012</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">003</uro:publicSurveySrcDescLod1>
						</uro:PublicSurveyDataQualityAttribute>
					</uro:publicSurveyDataQualityAttribute>
				</uro:DataQualityAttribute>
			</uro:bldgDataQualityAttribute>
			<uro:bldgDisasterRiskAttribute>
				<uro:RiverFloodingRiskAttribute>
					<uro:description codeSpace="../../codelists/RiverFloodingRiskAttribute_description.xml">10</uro:description>
					<uro:rank codeSpace="../../codelists/RiverFloodingRiskAttribute_rank.xml">1</uro:rank>
					<uro:depth uom="m">0.09</uro:depth>
					<uro:adminType codeSpace="../../codelists/RiverFloodingRiskAttribute_adminType.xml">2</uro:adminType>
					<uro:scale codeSpace="../../codelists/RiverFloodingRiskAttribute_scale.xml">2</uro:scale>
				</uro:RiverFloodingRiskAttribute>
			</uro:bldgDisasterRiskAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">100</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key100.xml">11</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">101</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key101.xml">1</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">102</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key102.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">103</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key103.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">104</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key104.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">105</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key105.xml">9</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">106</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key106.xml">10</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:buildingDetailAttribute>
				<uro:BuildingDetailAttribute>
					<uro:buildingRoofEdgeArea uom="m2">558.08765</uro:buildingRoofEdgeArea>
					<uro:fireproofStructureType codeSpace="../../codelists/BuildingDetailAttribute_fireproofStructureType.xml">1001</uro:fireproofStructureType>
					<uro:urbanPlanType codeSpace="../../codelists/Common_urbanPlanType.xml">21</uro:urbanPlanType>
					<uro:areaClassificationType codeSpace="../../codelists/Common_areaClassificationType.xml">22</uro:areaClassificationType>
					<uro:districtsAndZonesType codeSpace="../../codelists/Common_districtsAndZonesType.xml">6</uro:districtsAndZonesType>
					<uro:landUseType codeSpace="../../codelists/Common_landUseType.xml">214</uro:landUseType>
					<uro:detailedUsage codeSpace="../../codelists/BuildingDetailAttribute_detailedUsage.xml">1121</uro:detailedUsage>
					<uro:specifiedBuildingCoverageRate>60</uro:specifiedBuildingCoverageRate>
					<uro:specifiedFloorAreaRate>400</uro:specifiedFloorAreaRate>
					<uro:surveyYear>2021</uro:surveyYear>
				</uro:BuildingDetailAttribute>
			</uro:buildingDetailAttribute>
			<uro:buildingIDAttribute>
				<uro:BuildingIDAttribute>
					<uro:buildingID>13101-bldg-5003</uro:buildingID>
					<uro:prefecture codeSpace="../../codelists/Common_localPublicAuthorities.xml">13</uro:prefecture>
					<uro:city codeSpace="../../codelists/Common_localPublicAuthorities.xml">13101</uro:city>
				</uro:BuildingIDAttribute>
			</uro:buildingIDAttribute>
		</bldg:Building>
	</core:cityObjectMember>
	<core:cityObjectMember>
		<bldg:Building gml:id="bldg_880251ec-1d1a-46c1-81d9-f033a8a075f6">
			<core:creationDate>2024-03-15</core:creationDate>
			<gen:stringAttribute name="延べ面積換算係数">
				<gen:value>1</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="説明注記">
				<gen:value> </gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="大字・町コード">
				<gen:value>46</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="町・丁目コード">
				<gen:value>2</gen:value>
			</gen:stringAttribute>
			<gen:stringAttribute name="13+区市町村コード+大字・町コード+町・丁目コード">
				<gen:value>13101046002</gen:value>
			</gen:stringAttribute>
			<bldg:class codeSpace="../../codelists/Building_class.xml">3001</bldg:class>
			<bldg:usage codeSpace="../../codelists/Building_usage.xml">421</bldg:usage>
			<bldg:measuredHeight uom="m">7.1</bldg:measuredHeight>
			<bldg:storeysAboveGround>1</bldg:storeysAboveGround>
			<bldg:storeysBelowGround>0</bldg:storeysBelowGround>
			<bldg:lod0RoofEdge>
				<gml:MultiSurface>
					<gml:surfaceMember>
						<gml:Polygon>
							<gml:exterior>
								<gml:LinearRing>
									<gml:posList>35.677973424408556 139.73872219187342 0 35.67799307082576 139.7387177497604 0 35.67799687556039 139.7387430436065 0 35.678170629987115 139.7387036205279 0 35.67814326665921 139.7385232499502 0 35.677969873654185 139.73856256250576 0 35.677973316861824 139.73858542635725 0 35.67795340003815 139.7385898688212 0 35.677973424408556 139.73872219187342 0</gml:posList>
								</gml:LinearRing>
							</gml:exterior>
						</gml:Polygon>
					</gml:surfaceMember>
				</gml:MultiSurface>
			</bldg:lod0RoofEdge>
			<bldg:lod1Solid>
				<gml:Solid>
					<gml:exterior>
						<gml:CompositeSurface>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.677973424408556 139.73872219187342 26.7 35.67795340003815 139.7385898688212 26.7 35.677973316861824 139.73858542635725 26.7 35.677969873654185 139.73856256250576 26.7 35.67814326665921 139.7385232499502 26.7 35.678170629987115 139.7387036205279 26.7 35.67799687556039 139.7387430436065 26.7 35.67799307082576 139.7387177497604 26.7 35.677973424408556 139.73872219187342 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.677973424408556 139.73872219187342 26.7 35.67799307082576 139.7387177497604 26.7 35.67799307082576 139.7387177497604 30.599999999999998 35.677973424408556 139.73872219187342 30.599999999999998 35.677973424408556 139.73872219187342 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.67799307082576 139.7387177497604 26.7 35.67799687556039 139.7387430436065 26.7 35.67799687556039 139.7387430436065 30.599999999999998 35.67799307082576 139.7387177497604 30.599999999999998 35.67799307082576 139.7387177497604 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.67799687556039 139.7387430436065 26.7 35.678170629987115 139.7387036205279 26.7 35.678170629987115 139.7387036205279 30.599999999999998 35.67799687556039 139.7387430436065 30.599999999999998 35.67799687556039 139.7387430436065 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.678170629987115 139.7387036205279 26.7 35.67814326665921 139.7385232499502 26.7 35.67814326665921 139.7385232499502 30.599999999999998 35.678170629987115 139.7387036205279 30.599999999999998 35.678170629987115 139.7387036205279 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.67814326665921 139.7385232499502 26.7 35.677969873654185 139.73856256250576 26.7 35.677969873654185 139.73856256250576 30.599999999999998 35.67814326665921 139.7385232499502 30.599999999999998 35.67814326665921 139.7385232499502 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.677969873654185 139.73856256250576 26.7 35.677973316861824 139.73858542635725 26.7 35.677973316861824 139.73858542635725 30.599999999999998 35.677969873654185 139.73856256250576 30.599999999999998 35.677969873654185 139.73856256250576 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.677973316861824 139.73858542635725 26.7 35.67795340003815 139.7385898688212 26.7 35.67795340003815 139.7385898688212 30.599999999999998 35.677973316861824 139.73858542635725 30.599999999999998 35.677973316861824 139.73858542635725 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.67795340003815 139.7385898688212 26.7 35.677973424408556 139.73872219187342 26.7 35.677973424408556 139.73872219187342 30.599999999999998 35.67795340003815 139.7385898688212 30.599999999999998 35.67795340003815 139.7385898688212 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
							<gml:surfaceMember>
								<gml:Polygon>
									<gml:exterior>
										<gml:LinearRing>
											<gml:posList>35.677973424408556 139.73872219187342 30.599999999999998 35.67799307082576 139.7387177497604 30.599999999999998 35.67799687556039 139.7387430436065 30.599999999999998 35.678170629987115 139.7387036205279 30.599999999999998 35.67814326665921 139.7385232499502 30.599999999999998 35.677969873654185 139.73856256250576 30.599999999999998 35.677973316861824 139.73858542635725 30.599999999999998 35.67795340003815 139.7385898688212 30.599999999999998 35.677973424408556 139.73872219187342 30.599999999999998</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:CompositeSurface>
					</gml:exterior>
				</gml:Solid>
			</bldg:lod1Solid>
			<bldg:lod2Solid>
				<gml:Solid>
					<gml:exterior>
						<gml:CompositeSurface>
							<gml:surfaceMember xlink:href="#poly-179408f2-0594-4da6-9fa7-37a510a67049"/>
							<gml:surfaceMember xlink:href="#poly-f0165a3a-0d6f-4260-b0ec-908d6c62eef3"/>
							<gml:surfaceMember xlink:href="#poly-f784b2dd-f06a-4154-bb84-fd5f22a4d638"/>
							<gml:surfaceMember xlink:href="#poly-3856eba6-8d4d-4e87-b338-a22b9c5e7714"/>
							<gml:surfaceMember xlink:href="#poly-ff357938-10cb-4a09-9900-75412618c136"/>
							<gml:surfaceMember xlink:href="#poly-772426ce-80e7-4dae-af33-0c4c8df04f1b"/>
							<gml:surfaceMember xlink:href="#poly-a627612b-e82a-4338-9a73-29be73c45995"/>
							<gml:surfaceMember xlink:href="#poly-011bce38-5a02-4090-b12a-9634477e87c1"/>
							<gml:surfaceMember xlink:href="#poly-187d200e-ffc3-445d-b8a8-60d469d2e7e5"/>
							<gml:surfaceMember xlink:href="#poly-56ddc5bd-d53b-4eec-8d9e-56ef62dda058"/>
							<gml:surfaceMember xlink:href="#poly-4084e91b-da1a-47a1-ad3d-d5ed78c5ccdd"/>
							<gml:surfaceMember xlink:href="#poly-afac5d85-8ffa-4e20-beed-43ee8cf4b730"/>
							<gml:surfaceMember xlink:href="#poly-eeb7eb16-10bb-4e74-a3b4-f187455f15f5"/>
							<gml:surfaceMember xlink:href="#poly-918ee69e-1815-4859-be59-2bf27100a624"/>
							<gml:surfaceMember xlink:href="#poly-ce38f9c1-75d5-4e40-8459-4a199109db06"/>
							<gml:surfaceMember xlink:href="#poly-752079d0-353d-4263-be12-84f0ccb6a6bd"/>
						</gml:CompositeSurface>
					</gml:exterior>
				</gml:Solid>
			</bldg:lod2Solid>
			<bldg:boundedBy>
				<bldg:GroundSurface gml:id="surface-179408f2-0594-4da6-9fa7-37a510a67049">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-179408f2-0594-4da6-9fa7-37a510a67049">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-179408f2-0594-4da6-9fa7-37a510a67049">
											<gml:posList>35.677973424408556 139.73872219187342 26.7 35.67795340003816 139.7385898688212 26.7 35.677973316861824 139.73858542635725 26.7 35.67796987365419 139.73856256250576 26.7 35.67814326665922 139.7385232499502 26.7 35.67817062998712 139.7387036205279 26.7 35.67799687646176 139.73874304360544 26.7 35.67799307082576 139.7387177497604 26.7 35.677973424408556 139.73872219187342 26.7</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:GroundSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:RoofSurface gml:id="surface-f784b2dd-f06a-4154-bb84-fd5f22a4d638">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-f784b2dd-f06a-4154-bb84-fd5f22a4d638">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-f784b2dd-f06a-4154-bb84-fd5f22a4d638">
											<gml:posList>35.67814168565063 139.73861028267638 33.817 35.678144403894294 139.73862824242133 33.817 35.678155083238295 139.73862581043792 33.817 35.67815235598055 139.73860785070136 33.817 35.67814168565063 139.73861028267638 33.817</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:RoofSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:RoofSurface gml:id="surface-3856eba6-8d4d-4e87-b338-a22b9c5e7714">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-3856eba6-8d4d-4e87-b338-a22b9c5e7714">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-3856eba6-8d4d-4e87-b338-a22b9c5e7714">
											<gml:posList>35.67817062998712 139.7387036205279 30.1 35.678155083238295 139.73862581043792 30.1 35.678144403894294 139.73862824242133 30.1 35.67814168565063 139.73861028267638 30.1 35.67815235598055 139.73860785070136 30.1 35.67814326665922 139.7385232499502 30.1 35.67796987365419 139.73856256250576 30.1 35.677973316861824 139.73858542635725 30.1 35.67795340003816 139.7385898688212 30.1 35.677973424408556 139.73872219187342 30.1 35.67799307082576 139.7387177497604 30.1 35.67799687646176 139.73874304360544 30.1 35.67817062998712 139.7387036205279 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:RoofSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:RoofSurface gml:id="surface-f0165a3a-0d6f-4260-b0ec-908d6c62eef3">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-f0165a3a-0d6f-4260-b0ec-908d6c62eef3">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-f0165a3a-0d6f-4260-b0ec-908d6c62eef3">
											<gml:posList>35.67817062998712 139.7387036205279 30.1 35.67814326665922 139.7385232499502 30.1 35.67815235598055 139.73860785070136 30.1 35.678155083238295 139.73862581043792 30.1 35.67817062998712 139.7387036205279 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:RoofSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-56ddc5bd-d53b-4eec-8d9e-56ef62dda058">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-56ddc5bd-d53b-4eec-8d9e-56ef62dda058">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-56ddc5bd-d53b-4eec-8d9e-56ef62dda058">
											<gml:posList>35.678155083238295 139.73862581043792 30.1 35.67815235598055 139.73860785070136 30.1 35.67815235598055 139.73860785070136 33.817 35.678155083238295 139.73862581043792 33.817 35.678155083238295 139.73862581043792 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-ff357938-10cb-4a09-9900-75412618c136">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-ff357938-10cb-4a09-9900-75412618c136">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-ff357938-10cb-4a09-9900-75412618c136">
											<gml:posList>35.67796987365419 139.73856256250576 30.1 35.67814326665922 139.7385232499502 30.1 35.67814326665922 139.7385232499502 26.7 35.67796987365419 139.73856256250576 26.7 35.67796987365419 139.73856256250576 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-752079d0-353d-4263-be12-84f0ccb6a6bd">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-752079d0-353d-4263-be12-84f0ccb6a6bd">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-752079d0-353d-4263-be12-84f0ccb6a6bd">
											<gml:posList>35.67799687646176 139.73874304360544 30.1 35.67799307082576 139.7387177497604 30.1 35.67799307082576 139.7387177497604 26.7 35.67799687646176 139.73874304360544 26.7 35.67799687646176 139.73874304360544 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-011bce38-5a02-4090-b12a-9634477e87c1">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-011bce38-5a02-4090-b12a-9634477e87c1">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-011bce38-5a02-4090-b12a-9634477e87c1">
											<gml:posList>35.67815235598055 139.73860785070136 30.1 35.67814168565063 139.73861028267638 30.1 35.67814168565063 139.73861028267638 33.817 35.67815235598055 139.73860785070136 33.817 35.67815235598055 139.73860785070136 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-eeb7eb16-10bb-4e74-a3b4-f187455f15f5">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-eeb7eb16-10bb-4e74-a3b4-f187455f15f5">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-eeb7eb16-10bb-4e74-a3b4-f187455f15f5">
											<gml:posList>35.677973424408556 139.73872219187342 30.1 35.67795340003816 139.7385898688212 30.1 35.67795340003816 139.7385898688212 26.7 35.677973424408556 139.73872219187342 26.7 35.677973424408556 139.73872219187342 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-ce38f9c1-75d5-4e40-8459-4a199109db06">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-ce38f9c1-75d5-4e40-8459-4a199109db06">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-ce38f9c1-75d5-4e40-8459-4a199109db06">
											<gml:posList>35.67817062998712 139.7387036205279 30.1 35.67799687646176 139.73874304360544 30.1 35.67799687646176 139.73874304360544 26.7 35.67817062998712 139.7387036205279 26.7 35.67817062998712 139.7387036205279 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-afac5d85-8ffa-4e20-beed-43ee8cf4b730">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-afac5d85-8ffa-4e20-beed-43ee8cf4b730">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-afac5d85-8ffa-4e20-beed-43ee8cf4b730">
											<gml:posList>35.678144403894294 139.73862824242133 30.1 35.678155083238295 139.73862581043792 30.1 35.678155083238295 139.73862581043792 33.817 35.678144403894294 139.73862824242133 33.817 35.678144403894294 139.73862824242133 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-a627612b-e82a-4338-9a73-29be73c45995">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-a627612b-e82a-4338-9a73-29be73c45995">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-a627612b-e82a-4338-9a73-29be73c45995">
											<gml:posList>35.67795340003816 139.7385898688212 30.1 35.677973316861824 139.73858542635725 30.1 35.677973316861824 139.73858542635725 26.7 35.67795340003816 139.7385898688212 26.7 35.67795340003816 139.7385898688212 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-918ee69e-1815-4859-be59-2bf27100a624">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-918ee69e-1815-4859-be59-2bf27100a624">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-918ee69e-1815-4859-be59-2bf27100a624">
											<gml:posList>35.67799307082576 139.7387177497604 30.1 35.677973424408556 139.73872219187342 30.1 35.677973424408556 139.73872219187342 26.7 35.67799307082576 139.7387177497604 26.7 35.67799307082576 139.7387177497604 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-772426ce-80e7-4dae-af33-0c4c8df04f1b">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-772426ce-80e7-4dae-af33-0c4c8df04f1b">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-772426ce-80e7-4dae-af33-0c4c8df04f1b">
											<gml:posList>35.677973316861824 139.73858542635725 30.1 35.67796987365419 139.73856256250576 30.1 35.67796987365419 139.73856256250576 26.7 35.677973316861824 139.73858542635725 26.7 35.677973316861824 139.73858542635725 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-187d200e-ffc3-445d-b8a8-60d469d2e7e5">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-187d200e-ffc3-445d-b8a8-60d469d2e7e5">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-187d200e-ffc3-445d-b8a8-60d469d2e7e5">
											<gml:posList>35.67814326665922 139.7385232499502 30.1 35.67817062998712 139.7387036205279 30.1 35.67817062998712 139.7387036205279 26.7 35.67814326665922 139.7385232499502 26.7 35.67814326665922 139.7385232499502 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:boundedBy>
				<bldg:WallSurface gml:id="surface-4084e91b-da1a-47a1-ad3d-d5ed78c5ccdd">
					<bldg:lod2MultiSurface>
						<gml:MultiSurface>
							<gml:surfaceMember>
								<gml:Polygon gml:id="poly-4084e91b-da1a-47a1-ad3d-d5ed78c5ccdd">
									<gml:exterior>
										<gml:LinearRing gml:id="linr-4084e91b-da1a-47a1-ad3d-d5ed78c5ccdd">
											<gml:posList>35.67814168565063 139.73861028267638 30.1 35.678144403894294 139.73862824242133 30.1 35.678144403894294 139.73862824242133 33.817 35.67814168565063 139.73861028267638 33.817 35.67814168565063 139.73861028267638 30.1</gml:posList>
										</gml:LinearRing>
									</gml:exterior>
								</gml:Polygon>
							</gml:surfaceMember>
						</gml:MultiSurface>
					</bldg:lod2MultiSurface>
				</bldg:WallSurface>
			</bldg:boundedBy>
			<bldg:address>
				<core:Address>
					<core:xalAddress>
						<xAL:AddressDetails>
							<xAL:Country>
								<xAL:CountryName>日本</xAL:CountryName>
								<xAL:Locality>
									<xAL:LocalityName Type="Town">東京都千代田区永田町二丁目</xAL:LocalityName>
								</xAL:Locality>
							</xAL:Country>
						</xAL:AddressDetails>
					</core:xalAddress>
				</core:Address>
			</bldg:address>
			<uro:bldgDataQualityAttribute>
				<uro:DataQualityAttribute>
					<uro:geometrySrcDescLod0 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod0>
					<uro:geometrySrcDescLod1 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod1>
					<uro:geometrySrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">000</uro:geometrySrcDescLod2>
					<uro:geometrySrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_geometrySrcDesc.xml">999</uro:geometrySrcDescLod3>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">201</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">000</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">023</uro:thematicSrcDesc>
					<uro:thematicSrcDesc codeSpace="../../codelists/DataQualityAttribute_thematicSrcDesc.xml">400</uro:thematicSrcDesc>
					<uro:appearanceSrcDescLod2 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">1</uro:appearanceSrcDescLod2>
					<uro:appearanceSrcDescLod3 codeSpace="../../codelists/DataQualityAttribute_appearanceSrcDesc.xml">99</uro:appearanceSrcDescLod3>
					<uro:lodType codeSpace="../../codelists/Building_lodType.xml">2.0</uro:lodType>
					<uro:lod1HeightType codeSpace="../../codelists/DataQualityAttribute_lod1HeightType.xml">2</uro:lod1HeightType>
					<uro:publicSurveyDataQualityAttribute>
						<uro:PublicSurveyDataQualityAttribute>
							<uro:srcScaleLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod0>
							<uro:srcScaleLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod1>
							<uro:srcScaleLod2 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_srcScale.xml">1</uro:srcScaleLod2>
							<uro:publicSurveySrcDescLod0 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod0>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">023</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod1 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">012</uro:publicSurveySrcDescLod1>
							<uro:publicSurveySrcDescLod2 codeSpace="../../codelists/PublicSurveyDataQualityAttribute_geometrySrcDesc.xml">012</uro:publicSurveySrcDescLod2>
						</uro:PublicSurveyDataQualityAttribute>
					</uro:publicSurveyDataQualityAttribute>
				</uro:DataQualityAttribute>
			</uro:bldgDataQualityAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">100</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key100.xml">11</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">101</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key101.xml">1</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">102</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key102.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">103</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key103.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">104</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key104.xml">0</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">105</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key105.xml">9</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:bldgKeyValuePairAttribute>
				<uro:KeyValuePairAttribute>
					<uro:key codeSpace="../../codelists/KeyValuePairAttribute_key.xml">106</uro:key>
					<uro:codeValue codeSpace="../../codelists/KeyValuePairAttribute_key106.xml">10</uro:codeValue>
				</uro:KeyValuePairAttribute>
			</uro:bldgKeyValuePairAttribute>
			<uro:buildingDetailAttribute>
				<uro:BuildingDetailAttribute>
					<uro:buildingRoofEdgeArea uom="m2">342.7485</uro:buildingRoofEdgeArea>
					<uro:fireproofStructureType codeSpace="../../codelists/BuildingDetailAttribute_fireproofStructureType.xml">1001</uro:fireproofStructureType>
					<uro:urbanPlanType codeSpace="../../codelists/Common_urbanPlanType.xml">21</uro:urbanPlanType>
					<uro:areaClassificationType codeSpace="../../codelists/Common_areaClassificationType.xml">22</uro:areaClassificationType>
					<uro:districtsAndZonesType codeSpace="../../codelists/Common_districtsAndZonesType.xml">10</uro:districtsAndZonesType>
					<uro:landUseType codeSpace="../../codelists/Common_landUseType.xml">214</uro:landUseType>
					<uro:detailedUsage codeSpace="../../codelists/BuildingDetailAttribute_detailedUsage.xml">1110</uro:detailedUsage>
					<uro:specifiedBuildingCoverageRate>80</uro:specifiedBuildingCoverageRate>
					<uro:specifiedFloorAreaRate>500</uro:specifiedFloorAreaRate>
					<uro:surveyYear>2021</uro:surveyYear>
				</uro:BuildingDetailAttribute>
			</uro:buildingDetailAttribute>
			<uro:buildingIDAttribute>
				<uro:BuildingIDAttribute>
					<uro:buildingID>13101-bldg-4756</uro:buildingID>
					<uro:prefecture codeSpace="../../codelists/Common_localPublicAuthorities.xml">13</uro:prefecture>
					<uro:city codeSpace="../../codelists/Common_localPublicAuthorities.xml">13101</uro:city>
				</uro:BuildingIDAttribute>
			</uro:buildingIDAttribute>
		</bldg:Building>
	</core:cityObjectMember>
</core:CityModel>
